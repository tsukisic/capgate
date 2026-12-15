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
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/metrics"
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

	// DefaultLookbackDuration bounds how far back a newly started or offset-reset
	// entitlement subscriber rewinds via KIP-734 LookbackOffset. AdvanceWatermark
	// is strictly monotonic, so replaying recent events is idempotent.
	DefaultLookbackDuration = 15 * time.Minute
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

type eventRule struct {
	scopeKind     string
	evictEntCache bool
	includeKey    bool
}

var eventRules = map[string]eventRule{
	ActionPlanUpdated:      {scopeKind: identity.WatermarkScopePlan},
	ActionConsumerDisabled: {scopeKind: identity.WatermarkScopeConsumer, evictEntCache: true},
	ActionKeyRevoked:       {scopeKind: identity.WatermarkScopeConsumer, evictEntCache: true, includeKey: true},
	ActionGrantAdded:       {scopeKind: identity.WatermarkScopeConsumer, evictEntCache: true},
	ActionGrantDeleted:     {scopeKind: identity.WatermarkScopeConsumer, evictEntCache: true},
}

type eventTarget struct {
	scopeKind string
	scopeID   string
	wmKey     string
	applyEnt  bool
	applyKey  bool
}

func resolveEventTargets(ev Event) (targets []eventTarget, cacheKeys []string, err error) {
	if ev.Epoch <= 0 {
		return nil, nil, errors.New("epoch must be positive")
	}
	if ev.ScopeID == "" {
		return nil, nil, errors.New("scope_id is required")
	}
	if ev.ScopeKind != ScopeConsumer && ev.ScopeKind != ScopePlan {
		return nil, nil, fmt.Errorf("unknown scope_kind %q", ev.ScopeKind)
	}
	rule, ok := eventRules[ev.Action]
	if !ok {
		return nil, nil, fmt.Errorf("unknown action %q", ev.Action)
	}

	var id, wmKey string
	if rule.scopeKind == identity.WatermarkScopePlan {
		id = ev.PlanID
		if id == "" {
			id = ev.ScopeID
		}
		wmKey = identity.PlanWatermarkKey(id)
	} else {
		id = ev.ConsumerID
		if id == "" {
			id = ev.ScopeID
		}
		wmKey = identity.ConsumerWatermarkKey(id)
	}
	targets = append(targets, eventTarget{
		scopeKind: rule.scopeKind,
		scopeID:   id,
		wmKey:     wmKey,
		applyEnt:  true,
		applyKey:  true,
	})
	if rule.evictEntCache {
		cacheKeys = append(cacheKeys, CacheKey(id))
	}
	if rule.includeKey && ev.KeyHash != "" {
		targets = append(targets, eventTarget{
			scopeKind: identity.WatermarkScopeKey,
			scopeID:   ev.KeyHash,
			wmKey:     identity.KeyWatermarkKey(ev.KeyHash),
			applyKey:  true,
		})
		cacheKeys = append(cacheKeys, identity.KeyCacheKey(ev.KeyHash))
	}
	return targets, cacheKeys, nil
}

func validateEntitlementEvent(ev Event) error {
	_, _, err := resolveEventTargets(ev)
	return err
}

func eventRedisKeys(ev Event) (wmKeys []string, cacheKeys []string, err error) {
	targets, cacheKeys, err := resolveEventTargets(ev)
	if err != nil {
		return nil, nil, err
	}
	wmKeys = make([]string, len(targets))
	for i, t := range targets {
		wmKeys[i] = t.wmKey
	}
	return wmKeys, cacheKeys, nil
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
		host = "capgate"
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
		c.ClientID = "capgate"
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
// ("capgate-" + InstanceID) and applies monotonic version watermarks to Redis and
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
// static-membership consumer group ("capgate-" + cfg.InstanceID) and a
// DefaultLookbackDuration lookback window for initial and reset offsets.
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

	group := "capgate-" + cfg.InstanceID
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

	lookback := kgo.LookbackOffset(DefaultLookbackDuration)
	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID(cfg.ClientID+"-entitlement-"+cfg.InstanceID),
		kgo.ConsumerGroup(group),
		kgo.InstanceID(group),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.ConsumeStartOffset(lookback),
		kgo.ConsumeResetOffset(lookback),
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

// Group returns the Kafka consumer group ID ("capgate-" + instanceID).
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
	targets, _, err := resolveEventTargets(ev)
	if err != nil {
		return false
	}
	var advanced bool
	for _, t := range targets {
		if t.applyEnt && s.entCache != nil && s.entCache.AdvanceLocalWatermark(t.scopeKind, t.scopeID, ev.Epoch) {
			advanced = true
		}
		if t.applyKey && s.keyCache != nil && s.keyCache.AdvanceLocalWatermark(t.scopeKind, t.scopeID, ev.Epoch) {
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
					timer := time.NewTimer(s.cfg.RetryBackoff)
					select {
					case <-ctx.Done():
						timer.Stop()
						return
					case <-timer.C:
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
