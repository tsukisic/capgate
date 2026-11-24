package entitlement

import (
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/tsukisic/gateway/internal/identity"
	"github.com/tsukisic/gateway/internal/metrics"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	ScopeConsumer = "consumer"
	ScopePlan     = "plan"

	ActionPlanUpdated      = "plan_updated"
	ActionConsumerDisabled = "consumer_disabled"
	ActionKeyRevoked       = "key_revoked"
	ActionGrantAdded       = "grant_added"
	ActionGrantDeleted     = "grant_deleted"
)

// Event is the entitlement.v1 Kafka payload contract (DESIGN.md §5.2, §9.1).
// Re-exported as outbox.EntitlementEvent via a type alias.
type Event struct {
	EventID    string    `json:"event_id"`
	ScopeKind  string    `json:"scope_kind"`
	ScopeID    string    `json:"scope_id"`
	ConsumerID string    `json:"consumer_id,omitempty"`
	PlanID     string    `json:"plan_id,omitempty"`
	KeyHash    string    `json:"key_hash,omitempty"`
	Action     string    `json:"action"`
	Epoch      int64     `json:"epoch"`
	OccurredAt time.Time `json:"occurred_at"`
}

//go:embed lua/advance_watermark.lua
var advanceWatermarkLua string

var scriptAdvanceWatermark = redis.NewScript(advanceWatermarkLua)

// AdvanceResult reports the outcome of running advance_watermark.lua in Redis.
type AdvanceResult struct {
	AdvancedCount      int64
	DeletedCount       int64
	EffectiveWatermark int64
}

// AdvanceWatermark atomically advances the Redis monotonic watermarks for ev
// (with retention >= L2 TTL) and deletes stale target L2 cache keys whose
// stored version is strictly below the effective watermark.
func AdvanceWatermark(ctx context.Context, rdb *redis.Client, ev Event, wmTTL time.Duration) (AdvanceResult, error) {
	if rdb == nil {
		return AdvanceResult{}, nil
	}
	wmKeys, cacheKeys, err := eventRedisKeys(ev)
	if err != nil {
		return AdvanceResult{}, err
	}
	keys := make([]string, 0, len(wmKeys)+len(cacheKeys))
	keys = append(keys, wmKeys...)
	keys = append(keys, cacheKeys...)

	raw, err := scriptAdvanceWatermark.Run(ctx, rdb, keys, len(wmKeys), ev.Epoch, wmTTL.Milliseconds()).Int64Slice()
	if err != nil {
		return AdvanceResult{}, err
	}
	if len(raw) != 3 {
		return AdvanceResult{}, fmt.Errorf("entitlement: unexpected advance_watermark.lua result length %d", len(raw))
	}
	return AdvanceResult{
		AdvancedCount:      raw[0],
		DeletedCount:       raw[1],
		EffectiveWatermark: raw[2],
	}, nil
}

func validateEntitlementEvent(ev Event) error {
	if ev.Epoch <= 0 {
		return errors.New("epoch must be positive")
	}
	if ev.ScopeID == "" {
		return errors.New("scope_id is required")
	}
	switch ev.ScopeKind {
	case ScopeConsumer, ScopePlan:
	default:
		return fmt.Errorf("unknown scope_kind %q", ev.ScopeKind)
	}
	switch ev.Action {
	case ActionPlanUpdated,
		ActionConsumerDisabled,
		ActionKeyRevoked,
		ActionGrantAdded,
		ActionGrantDeleted:
		return nil
	default:
		return fmt.Errorf("unknown action %q", ev.Action)
	}
}

func eventRedisKeys(ev Event) (wmKeys []string, cacheKeys []string, err error) {
	if err := validateEntitlementEvent(ev); err != nil {
		return nil, nil, err
	}
	switch ev.Action {
	case ActionPlanUpdated:
		planID := ev.PlanID
		if planID == "" {
			planID = ev.ScopeID
		}
		return []string{identity.PlanWatermarkKey(planID)}, nil, nil

	case ActionKeyRevoked:
		cid := ev.ConsumerID
		if cid == "" {
			cid = ev.ScopeID
		}
		wmKeys = append(wmKeys, identity.ConsumerWatermarkKey(cid))
		cacheKeys = append(cacheKeys, CacheKey(cid))
		if ev.KeyHash != "" {
			wmKeys = append(wmKeys, identity.KeyWatermarkKey(ev.KeyHash))
			cacheKeys = append(cacheKeys, identity.KeyCacheKey(ev.KeyHash))
		}
		return wmKeys, cacheKeys, nil

	case ActionConsumerDisabled,
		ActionGrantAdded,
		ActionGrantDeleted:
		cid := ev.ConsumerID
		if cid == "" {
			cid = ev.ScopeID
		}
		return []string{identity.ConsumerWatermarkKey(cid)}, []string{CacheKey(cid)}, nil
	}
	return nil, nil, fmt.Errorf("unsupported action %q", ev.Action)
}

// SubscriberConfig configures a gateway instance's independent entitlement.v1 consumer.
type SubscriberConfig struct {
	Brokers       []string
	Topic         string
	ClientID      string
	InstanceID    string
	WatermarkTTL  time.Duration
	RedisTimeout  time.Duration
	RetryBackoff  time.Duration
	CommitTimeout time.Duration
}

func defaultInstanceID() string {
	host, err := os.Hostname()
	if err != nil || strings.TrimSpace(host) == "" {
		host = "gw"
	}
	host = strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			return r
		}
		return '-'
	}, host)
	suffix := rand.Text()
	if len(suffix) > 8 {
		suffix = strings.ToLower(suffix[:8])
	}
	return host + "-" + suffix
}

func (c SubscriberConfig) withDefaults() SubscriberConfig {
	if c.Topic == "" {
		c.Topic = "entitlement.v1"
	}
	if c.ClientID == "" {
		c.ClientID = "gateway"
	}
	if c.InstanceID == "" {
		c.InstanceID = defaultInstanceID()
	}
	if c.WatermarkTTL <= 0 {
		c.WatermarkTTL = WatermarkTTL(10*time.Minute, 60*time.Second, 2*time.Second)
	}
	if c.RedisTimeout <= 0 {
		c.RedisTimeout = 2 * time.Second
	}
	if c.RetryBackoff <= 0 {
		c.RetryBackoff = 100 * time.Millisecond
	}
	if c.CommitTimeout <= 0 {
		c.CommitTimeout = 5 * time.Second
	}
	return c
}

// Subscriber consumes entitlement.v1 in an instance-unique Kafka consumer group
// ("gw-" + InstanceID) and applies monotonic version watermarks to Redis and
// in-process L1 caches.
type Subscriber struct {
	client   *kgo.Client
	redis    *redis.Client
	entCache *Cache
	keyCache *identity.APIKeyCache
	metrics  *metrics.Metrics
	cfg      SubscriberConfig
	group    string
	log      *slog.Logger

	readyOnce sync.Once
	readyCh   chan struct{}
}

// NewSubscriber builds an entitlement.v1 subscriber with an instance-unique
// consumer group ("gw-" + cfg.InstanceID) starting at the latest offset.
func NewSubscriber(
	rdb *redis.Client,
	entCache *Cache,
	keyCache *identity.APIKeyCache,
	m *metrics.Metrics,
	cfg SubscriberConfig,
	log *slog.Logger,
) (*Subscriber, error) {
	cfg = cfg.withDefaults()
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafka.brokers: at least one broker is required")
	}

	group := "gw-" + cfg.InstanceID
	s := &Subscriber{
		redis:    rdb,
		entCache: entCache,
		keyCache: keyCache,
		metrics:  m,
		cfg:      cfg,
		group:    group,
		log:      log,
		readyCh:  make(chan struct{}),
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID(cfg.ClientID+"-entitlement-"+cfg.InstanceID),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
		kgo.DisableAutoCommit(),
		kgo.FetchMaxWait(250*time.Millisecond),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, assigned map[string][]int32) {
			for _, parts := range assigned {
				if len(parts) > 0 {
					s.markReady()
					return
				}
			}
		}),
		kgo.OnPartitionsRevoked(func(ctx context.Context, cl *kgo.Client, _ map[string][]int32) {
			if err := cl.CommitMarkedOffsets(ctx); err != nil {
				s.log.Warn("entitlement subscriber commit marked offsets on revoke failed", "group", group, "error", err)
			}
		}),
	)
	if err != nil {
		return nil, err
	}
	s.client = client
	return s, nil
}

// Group returns the Kafka consumer group ID ("gw-" + instanceID).
func (s *Subscriber) Group() string { return s.group }

// Ready returns a channel that closes once the subscriber has been assigned at
// least one partition of entitlement.v1.
func (s *Subscriber) Ready() <-chan struct{} { return s.readyCh }

func (s *Subscriber) markReady() {
	s.readyOnce.Do(func() { close(s.readyCh) })
}

// Close releases the underlying Kafka client.
func (s *Subscriber) Close() {
	if s.client != nil {
		s.client.Close()
	}
}

// ApplyEvent advances both Redis and in-process L1 monotonic watermarks for ev
// and evicts any stale cache entries below ev.Epoch.
func (s *Subscriber) ApplyEvent(ctx context.Context, ev Event) error {
	if err := validateEntitlementEvent(ev); err != nil {
		return err
	}

	var redisErr error
	var res AdvanceResult
	if s.redis != nil {
		rCtx, cancel := context.WithTimeout(ctx, s.cfg.RedisTimeout)
		res, redisErr = AdvanceWatermark(rCtx, s.redis, ev, s.cfg.WatermarkTTL)
		cancel()
	}

	// Always advance local L1 watermarks and evict stale L1 entries even if Redis
	// returned a transient error so this instance immediately stops serving stale L1.
	localAdvanced := s.applyLocal(ev)

	if redisErr != nil {
		s.metrics.IncEntitlementWatermark("error")
		return redisErr
	}
	if res.AdvancedCount > 0 || localAdvanced {
		s.metrics.IncEntitlementWatermark("advanced")
	} else {
		s.metrics.IncEntitlementWatermark("stale_event")
	}
	return nil
}

func (s *Subscriber) applyLocal(ev Event) bool {
	var advanced bool
	switch ev.Action {
	case ActionPlanUpdated:
		planID := ev.PlanID
		if planID == "" {
			planID = ev.ScopeID
		}
		if s.entCache != nil && s.entCache.AdvanceLocalWatermark(identity.WatermarkScopePlan, planID, ev.Epoch) {
			advanced = true
		}
		if s.keyCache != nil && s.keyCache.AdvanceLocalWatermark(identity.WatermarkScopePlan, planID, ev.Epoch) {
			advanced = true
		}
	case ActionKeyRevoked:
		cid := ev.ConsumerID
		if cid == "" {
			cid = ev.ScopeID
		}
		if s.entCache != nil && s.entCache.AdvanceLocalWatermark(identity.WatermarkScopeConsumer, cid, ev.Epoch) {
			advanced = true
		}
		if s.keyCache != nil {
			if s.keyCache.AdvanceLocalWatermark(identity.WatermarkScopeConsumer, cid, ev.Epoch) {
				advanced = true
			}
			if ev.KeyHash != "" && s.keyCache.AdvanceLocalWatermark(identity.WatermarkScopeKey, ev.KeyHash, ev.Epoch) {
				advanced = true
			}
		}
	case ActionConsumerDisabled,
		ActionGrantAdded,
		ActionGrantDeleted:
		cid := ev.ConsumerID
		if cid == "" {
			cid = ev.ScopeID
		}
		if s.entCache != nil && s.entCache.AdvanceLocalWatermark(identity.WatermarkScopeConsumer, cid, ev.Epoch) {
			advanced = true
		}
		if s.keyCache != nil && s.keyCache.AdvanceLocalWatermark(identity.WatermarkScopeConsumer, cid, ev.Epoch) {
			advanced = true
		}
	}
	return advanced
}

// Run continuously polls entitlement.v1, applies monotonic watermarks, and
// commits offsets after successful processing until ctx is canceled.
func (s *Subscriber) Run(ctx context.Context) {
	defer func() {
		commitCtx, cancel := context.WithTimeout(context.Background(), s.cfg.CommitTimeout)
		defer cancel()
		if err := s.client.CommitMarkedOffsets(commitCtx); err != nil {
			s.log.Warn("entitlement subscriber final offset commit failed", "group", s.group, "error", err)
		}
	}()

	for ctx.Err() == nil {
		fetches := s.client.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, fe := range errs {
				if errors.Is(fe.Err, context.Canceled) {
					continue
				}
				s.log.Warn("entitlement subscriber fetch error",
					"group", s.group, "topic", fe.Topic, "partition", fe.Partition, "error", fe.Err)
			}
		}

		var marked bool
		fetches.EachRecord(func(rec *kgo.Record) {
			if ctx.Err() != nil {
				return
			}
			var ev Event
			if err := json.Unmarshal(rec.Value, &ev); err != nil {
				s.log.Warn("entitlement subscriber skipping malformed JSON event",
					"group", s.group, "topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset, "error", err)
				s.client.MarkCommitRecords(rec)
				marked = true
				return
			}
			if err := validateEntitlementEvent(ev); err != nil {
				s.log.Warn("entitlement subscriber skipping invalid entitlement event",
					"group", s.group, "topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset, "error", err)
				s.client.MarkCommitRecords(rec)
				marked = true
				return
			}

			for ctx.Err() == nil {
				if err := s.ApplyEvent(ctx, ev); err != nil {
					if ctx.Err() != nil {
						return
					}
					s.log.Warn("entitlement subscriber apply event failed; retrying",
						"group", s.group, "event_id", ev.EventID, "action", ev.Action, "epoch", ev.Epoch, "error", err)
					select {
					case <-ctx.Done():
						return
					case <-time.After(s.cfg.RetryBackoff):
					}
					continue
				}
				s.client.MarkCommitRecords(rec)
				marked = true
				break
			}
		})

		if marked && ctx.Err() == nil {
			commitCtx, cancel := context.WithTimeout(ctx, s.cfg.CommitTimeout)
			if err := s.client.CommitMarkedOffsets(commitCtx); err != nil && ctx.Err() == nil {
				s.log.Warn("entitlement subscriber commit offsets failed", "group", s.group, "error", err)
			}
			cancel()
		}
	}
}
