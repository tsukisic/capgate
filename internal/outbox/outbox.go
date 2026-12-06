// Package outbox implements the transactional outbox writer, usage event contract,
// Kafka topic/producer helpers, and the polling Relay worker.
package outbox

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/entitlement"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"gorm.io/gorm"
)

// UsageEvent is the usage.v1 Kafka payload contract (DESIGN.md §9.1).
type UsageEvent struct {
	EventID         string    `json:"event_id"`
	RequestID       string    `json:"request_id"`
	ConsumerID      string    `json:"consumer_id"`
	Capability      string    `json:"capability"`
	Kind            string    `json:"kind"`
	InputTokens     int64     `json:"input_tokens"`
	CachedTokens    int64     `json:"cached_tokens"`
	ReasoningTokens int64     `json:"reasoning_tokens"`
	OutputTokens    int64     `json:"output_tokens"`
	UsageStatus     string    `json:"usage_status"`
	Cost            int64     `json:"cost"`
	FinishedAt      time.Time `json:"finished_at"`
}

const (
	EntitlementScopeConsumer = entitlement.ScopeConsumer
	EntitlementScopePlan     = entitlement.ScopePlan

	EntitlementActionPlanUpdated      = entitlement.ActionPlanUpdated
	EntitlementActionConsumerDisabled = entitlement.ActionConsumerDisabled
	EntitlementActionKeyRevoked       = entitlement.ActionKeyRevoked
	EntitlementActionGrantAdded       = entitlement.ActionGrantAdded
	EntitlementActionGrantDeleted     = entitlement.ActionGrantDeleted
)

// EntitlementEvent is the entitlement.v1 Kafka payload contract (DESIGN.md §5.2, §9.1).
type EntitlementEvent = entitlement.Event

// NewEventID generates a globally unique event identifier.
func NewEventID() string {
	return "evt_" + rand.Text()
}

// InsertTx appends a JSON event to capgate.outbox inside an existing PostgreSQL transaction.
func InsertTx(tx *gorm.DB, topic, key string, payload any) error {
	if topic == "" {
		return errors.New("outbox: topic is required")
	}
	if key == "" {
		return errors.New("outbox: key is required")
	}
	var raw []byte
	switch v := payload.(type) {
	case json.RawMessage:
		raw = v
	case []byte:
		raw = v
	default:
		var err error
		raw, err = json.Marshal(payload)
		if err != nil {
			return fmt.Errorf("outbox: marshal payload: %w", err)
		}
	}
	if !json.Valid(raw) {
		return errors.New("outbox: payload must be valid JSON")
	}
	return tx.Exec(insertOutboxSQL, topic, key, string(raw)).Error
}

// InsertRawTx appends a pre-serialized JSON payload to capgate.outbox inside tx (used for DLQ replay).
func InsertRawTx(tx *gorm.DB, topic, key string, raw []byte) error {
	if topic == "" {
		return errors.New("outbox: topic is required")
	}
	if !json.Valid(raw) {
		return errors.New("outbox: payload must be valid JSON")
	}
	return tx.Exec(insertOutboxSQL, topic, key, string(raw)).Error
}

// NewProducer creates an idempotent franz-go Kafka producer configured with
// RequiredAcks=AllISRAcks and an explicit broker ack timeout.
func NewProducer(cfg config.KafkaConfig) (*kgo.Client, error) {
	cfg = cfg.WithDefaults()
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafka.brokers: at least one broker is required")
	}
	return kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID(cfg.ClientID),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProduceRequestTimeout(cfg.ProduceTimeout),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
	)
}

// EnsureTopics creates any missing topics on a single-node KRaft cluster with replication factor 1.
func EnsureTopics(ctx context.Context, brokers []string, topics map[string]int32) error {
	if len(brokers) == 0 {
		return errors.New("kafka.brokers: at least one broker is required")
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return err
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	for topic, partitions := range topics {
		if partitions <= 0 {
			partitions = 1
		}
		resp, err := adm.CreateTopics(ctx, partitions, 1, nil, topic)
		if err != nil {
			return fmt.Errorf("create topic %s: %w", topic, err)
		}
		for _, t := range resp {
			if t.Err != nil && !errors.Is(t.Err, kerr.TopicAlreadyExists) {
				return fmt.Errorf("create topic %s: %w", t.Topic, t.Err)
			}
		}
	}
	return nil
}
