package route

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/metrics"
)

const (
	cooldownRedisTimeout = 500 * time.Millisecond
	cooldownSyncInterval = time.Second
	cooldownKeyPrefix    = "cool:"
)

type cooldownEntry struct {
	until     time.Time
	failures  int
	checkedAt time.Time
}

// CooldownTracker tracks per-upstream failure streaks and temporary cooldown
// windows. When Redis is configured, cooldown windows are shared across gateway
// instances with short timeouts and strict fail-open semantics so Redis hiccups
// never block routing.
type CooldownTracker struct {
	rdb     *redis.Client
	metrics *metrics.Metrics
	log     *slog.Logger
	now     func() time.Time

	mu      sync.Mutex
	entries map[string]*cooldownEntry
}

func newCooldownTracker(rdb *redis.Client, m *metrics.Metrics, log *slog.Logger) *CooldownTracker {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &CooldownTracker{
		rdb:     rdb,
		metrics: m,
		log:     log,
		now:     time.Now,
		entries: make(map[string]*cooldownEntry),
	}
}

// Remaining reports how much cooldown duration remains for upstream (0 if healthy).
func (t *CooldownTracker) Remaining(ctx context.Context, upstream string) time.Duration {
	if t == nil || upstream == "" {
		return 0
	}
	now := t.now()
	t.mu.Lock()
	entry := t.entries[upstream]
	if entry != nil && now.Before(entry.until) {
		rem := entry.until.Sub(now)
		t.mu.Unlock()
		return rem
	}
	needSync := t.rdb != nil && (entry == nil || now.Sub(entry.checkedAt) >= cooldownSyncInterval)
	t.mu.Unlock()

	if !needSync {
		return 0
	}
	syncCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cooldownRedisTimeout)
	pttl, err := t.rdb.PTTL(syncCtx, cooldownKeyPrefix+upstream).Result()
	cancel()
	if err != nil {
		t.log.Warn("routing cooldown redis lookup failed (fail-open)", "upstream", upstream, "error", err)
		return 0
	}

	now = t.now()
	t.mu.Lock()
	defer t.mu.Unlock()
	entry = t.entries[upstream]
	if entry == nil {
		entry = &cooldownEntry{}
		t.entries[upstream] = entry
	}
	entry.checkedAt = now
	if pttl > 0 {
		if until := now.Add(pttl); until.After(entry.until) {
			entry.until = until
		}
		return entry.until.Sub(now)
	}
	return 0
}

// RecordSuccess clears any failure streak and active cooldown for upstream.
func (t *CooldownTracker) RecordSuccess(ctx context.Context, upstream string) {
	if t == nil || upstream == "" {
		return
	}
	t.mu.Lock()
	entry := t.entries[upstream]
	hadState := entry != nil && (entry.failures > 0 || !entry.until.IsZero())
	if entry != nil {
		entry.failures = 0
		entry.until = time.Time{}
		entry.checkedAt = t.now()
	}
	t.mu.Unlock()

	if hadState && t.rdb != nil {
		delCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cooldownRedisTimeout)
		if err := t.rdb.Del(delCtx, cooldownKeyPrefix+upstream).Err(); err != nil {
			t.log.Warn("routing cooldown redis clear failed (fail-open)", "upstream", upstream, "error", err)
		}
		cancel()
	}
}

// RecordFailure records an attempt failure and activates cooldown when triggered
// (immediately on HTTP 429, or once consecutive retryable failures reach threshold).
func (t *CooldownTracker) RecordFailure(ctx context.Context, upstream string, attempt call.Attempt, cfg config.CooldownConfig) time.Duration {
	if t == nil || upstream == "" || !cfg.EffectiveEnabled() {
		return 0
	}
	reason, immediate := classifyCooldownFailure(attempt)
	if reason == "" {
		return 0
	}
	cfg = cfg.WithDefaults()
	now := t.now()

	t.mu.Lock()
	entry := t.entries[upstream]
	if entry == nil {
		entry = &cooldownEntry{}
		t.entries[upstream] = entry
	}
	entry.failures++
	failures := entry.failures

	var dur time.Duration
	if immediate {
		if attempt.RetryAfter > 0 {
			dur = clampDuration(attempt.RetryAfter, cfg.BaseDuration, cfg.MaxDuration)
		} else {
			dur = backoffDuration(cfg.BaseDuration, cfg.MaxDuration, failures-1)
		}
	} else if failures >= cfg.FailureThreshold {
		dur = backoffDuration(cfg.BaseDuration, cfg.MaxDuration, failures-cfg.FailureThreshold)
	}

	if dur > 0 {
		until := now.Add(dur)
		if until.After(entry.until) {
			entry.until = until
		}
		entry.checkedAt = now
	}
	t.mu.Unlock()

	if dur <= 0 {
		return 0
	}
	t.metrics.IncUpstreamCooldown(upstream, reason)
	if t.rdb != nil {
		setCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cooldownRedisTimeout)
		if err := t.rdb.Set(setCtx, cooldownKeyPrefix+upstream, "1", dur).Err(); err != nil {
			t.log.Warn("routing cooldown redis write failed (fail-open)", "upstream", upstream, "error", err)
		}
		cancel()
	}
	return dur
}

func classifyCooldownFailure(a call.Attempt) (reason string, immediate bool) {
	if a.Status == call.StatusSucceeded || a.Status == call.StatusClientCanceled || a.Status == call.StatusClientWriteError || a.Status == call.StatusRejected {
		return "", false
	}
	if a.HTTPStatus == http.StatusTooManyRequests {
		return "rate_limit", true
	}
	if a.HTTPStatus >= 500 {
		return "server_error", false
	}
	if a.HTTPStatus >= 400 && a.HTTPStatus < 500 {
		return "", false
	}
	switch a.Status {
	case call.StatusUpstreamIdleTimeout:
		return "timeout", false
	case call.StatusUpstreamError, call.StatusBrokenStream, call.StatusUpstreamKeyMissing:
		return "transport", false
	default:
		if a.Retryable() {
			return "transport", false
		}
		return "", false
	}
}

func backoffDuration(base, maxDur time.Duration, exponent int) time.Duration {
	if exponent < 0 {
		exponent = 0
	}
	if exponent > 10 {
		exponent = 10
	}
	d := base << exponent
	return clampDuration(d, base, maxDur)
}

func clampDuration(d, minDur, maxDur time.Duration) time.Duration {
	if d < minDur {
		return minDur
	}
	if d > maxDur {
		return maxDur
	}
	return d
}
