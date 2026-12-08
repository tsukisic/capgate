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
	"github.com/tsukisic/capgate/internal/pricing"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"gorm.io/gorm"
)

const (
	// UsageEventTypeUsage marks a regular usage/billing event (also implied when EventType is empty).
	UsageEventTypeUsage = "usage"
	// UsageEventTypeRelease marks a zero-cost reservation-release intent that settles Redis
	// pending state without debiting PG wallets or incrementing rollup usage counters.
	UsageEventTypeRelease = "release"
	// UsageEventTypeWalletSync marks a durable monotonic Redis wallet balance refresh intent
	// written in the same PG transaction as a top-up so Redis catches up even if immediate
	// refresh fails or the gateway crashes after commit.
	UsageEventTypeWalletSync = "wallet_sync"
)

// UsageEvent is the usage.v1 Kafka payload contract (DESIGN.md §9.1).
type UsageEvent struct {
	EventID         string    `json:"event_id"`
	EventType       string    `json:"event_type,omitempty"`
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
	Rerouted        bool      `json:"rerouted,omitempty"`
	FirstOutputMs   *int64    `json:"first_output_ms,omitempty"`
	FinishedAt      time.Time `json:"finished_at"`
}

// IsRelease reports whether this usage.v1 event is a reservation-release-only intent.
func (e UsageEvent) IsRelease() bool {
	return e.EventType == UsageEventTypeRelease
}

// IsWalletSync reports whether this usage.v1 event is a durable wallet balance refresh intent.
func (e UsageEvent) IsWalletSync() bool {
	return e.EventType == UsageEventTypeWalletSync
}

// IsNonUsage reports whether this usage.v1 event carries no request usage/billing rollup.
func (e UsageEvent) IsNonUsage() bool {
	return e.IsRelease() || e.IsWalletSync()
}

// Validate checks producer-side invariants before writing a UsageEvent into capgate.outbox.
func (e UsageEvent) Validate() error {
	if e.EventID == "" {
		return errors.New("outbox: usage event_id is required")
	}
	if e.ConsumerID == "" {
		return errors.New("outbox: usage consumer_id is required")
	}
	switch e.EventType {
	case "", UsageEventTypeUsage, UsageEventTypeRelease, UsageEventTypeWalletSync:
	default:
		return fmt.Errorf("outbox: invalid usage event_type %q", e.EventType)
	}
	if !e.IsWalletSync() && e.RequestID == "" {
		return errors.New("outbox: usage request_id is required")
	}
	if e.Cost < 0 || e.Cost > pricing.MaxSafeAmount {
		return fmt.Errorf("outbox: usage cost out of safe range: %d", e.Cost)
	}
	if e.IsNonUsage() && e.Cost != 0 {
		return fmt.Errorf("outbox: non-usage event must have zero cost, got %d", e.Cost)
	}
	if e.InputTokens < 0 || e.CachedTokens < 0 || e.ReasoningTokens < 0 || e.OutputTokens < 0 {
		return errors.New("outbox: usage token counts must be non-negative")
	}
	if e.FirstOutputMs != nil && *e.FirstOutputMs < 0 {
		return fmt.Errorf("outbox: usage first_output_ms must be non-negative: %d", *e.FirstOutputMs)
	}
	return nil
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

// InsertTx validates and appends a JSON event to capgate.outbox inside an existing PostgreSQL transaction.
func InsertTx(tx *gorm.DB, topic, key string, payload any) error {
	if topic == "" {
		return errors.New("outbox: topic is required")
	}
	if key == "" {
		return errors.New("outbox: key is required")
	}
	if v, ok := payload.(interface{ Validate() error }); ok {
		if err := v.Validate(); err != nil {
			return err
		}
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
