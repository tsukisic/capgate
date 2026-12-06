package outbox_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/outbox"
	"github.com/tsukisic/capgate/internal/outbox/kafkatest"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/twmb/franz-go/pkg/kgo"
	"gorm.io/gorm"
)

type failingProducer struct {
	err error
}

func (f failingProducer) ProduceSync(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	res := make(kgo.ProduceResults, len(rs))
	for i, r := range rs {
		res[i] = kgo.ProduceResult{Record: r, Err: f.err}
	}
	return res
}

func TestRelayPublishRollbackAndCleanup(t *testing.T) {
	db := pgtest.Open(t)
	brokers := kafkatest.Start(t)
	kafkatest.EnsureTopics(t, brokers, map[string]int32{"usage.v1": 2})

	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Second)
	ev := outbox.UsageEvent{
		EventID:      "evt-relay-1",
		RequestID:    "req-relay-1",
		ConsumerID:   "me",
		Capability:   "chat-default",
		Kind:         "chat",
		InputTokens:  12,
		OutputTokens: 8,
		UsageStatus:  "reported",
		Cost:         150,
		FinishedAt:   now,
	}
	if err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		return outbox.InsertTx(tx, "usage.v1", ev.ConsumerID, ev)
	}); err != nil {
		t.Fatal(err)
	}

	// Broker failure rolls back PG transaction leaving published_at NULL.
	boom := errors.New("broker unavailable")
	failRelay := outbox.NewRelay(db, failingProducer{err: boom}, outbox.RelayConfig{BatchSize: 10}, slog.New(slog.DiscardHandler))
	if n, err := failRelay.RelayOnce(ctx); !errors.Is(err, boom) || n != 0 {
		t.Fatalf("expected rollback on produce failure: n=%d err=%v", n, err)
	}
	var unpublished int64
	if err := db.Raw(`SELECT count(*) FROM capgate.outbox WHERE published_at IS NULL`).Scan(&unpublished).Error; err != nil || unpublished != 1 {
		t.Fatalf("unpublished after rollback=%d, err=%v", unpublished, err)
	}

	// Real Kafka producer succeeds and marks published_at.
	prod, err := outbox.NewProducer(config.KafkaConfig{Brokers: brokers, ProduceTimeout: 5 * time.Second, ClientID: "test-relay"})
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()

	relay := outbox.NewRelay(db, prod, outbox.RelayConfig{BatchSize: 10, ProduceTimeout: 5 * time.Second, Retention: 7 * 24 * time.Hour}, slog.New(slog.DiscardHandler))
	n, err := relay.RelayOnce(ctx)
	if err != nil || n != 1 {
		t.Fatalf("RelayOnce: n=%d err=%v", n, err)
	}
	if err := db.Raw(`SELECT count(*) FROM capgate.outbox WHERE published_at IS NULL`).Scan(&unpublished).Error; err != nil || unpublished != 0 {
		t.Fatalf("unpublished after success=%d, err=%v", unpublished, err)
	}

	// Verify message landed on usage.v1 with key=consumer_id and intact JSON.
	consumer, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics("usage.v1"))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	pollCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	fetches := consumer.PollRecords(pollCtx, 1)
	if err := fetches.Err(); err != nil {
		t.Fatal(err)
	}
	records := fetches.Records()
	if len(records) != 1 || string(records[0].Key) != "me" {
		t.Fatalf("unexpected records: %+v", records)
	}
	var got outbox.UsageEvent
	if err := json.Unmarshal(records[0].Value, &got); err != nil {
		t.Fatal(err)
	}
	if got.EventID != ev.EventID || got.RequestID != ev.RequestID || got.Cost != ev.Cost {
		t.Fatalf("event mismatch: got=%+v want=%+v", got, ev)
	}

	// CleanupPublishedBefore removes only old published rows.
	if err := db.Exec(`UPDATE capgate.outbox SET published_at = now() - interval '8 days'`).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		return outbox.InsertTx(tx, "usage.v1", "me", outbox.UsageEvent{EventID: "evt-fresh", RequestID: "req-fresh", ConsumerID: "me"})
	}); err != nil {
		t.Fatal(err)
	}
	deleted, err := relay.CleanupPublished(ctx)
	if err != nil || deleted != 1 {
		t.Fatalf("CleanupPublished: deleted=%d err=%v", deleted, err)
	}
	var remaining int64
	if err := db.Raw(`SELECT count(*) FROM capgate.outbox`).Scan(&remaining).Error; err != nil || remaining != 1 {
		t.Fatalf("remaining outbox=%d (want 1), err=%v", remaining, err)
	}
}
