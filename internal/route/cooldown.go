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

// cooldownExtendScript atomically sets or extends cool:{upstream} without
// allowing a shorter concurrent failure (e.g. a 5s 429) to shorten a longer
// existing cooldown (e.g. a max_duration 401/403 auth_error cooldown).
var cooldownExtendScript = redis.NewScript(`
local ttl = tonumber(ARGV[1])
if ttl == nil or ttl <= 0 then
  return 0
end
local cur = redis.call('PTTL', KEYS[1])
if cur > ttl then
  return 0
end
redis.call('SET', KEYS[1], '1', 'PX', ttl)
return 1
`)

type cooldownEntry struct {
	until               time.Time
	failures            int
	firstOutputFailures int
	checkedAt           time.Time
}

type cooldownMode uint8

const (
	cooldownNone cooldownMode = iota
	cooldownThreshold
	cooldownImmediateBackoff
	cooldownImmediateMax
	cooldownFirstOutputThreshold
)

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
	hadState := entry != nil && (entry.failures > 0 || entry.firstOutputFailures > 0 || !entry.until.IsZero())
	if entry != nil {
		entry.failures = 0
		entry.firstOutputFailures = 0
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
// (immediately on HTTP 429 / in-stream rate_limit_error / HTTP 401 / HTTP 403,
// or once consecutive retryable failures reach threshold).
func (t *CooldownTracker) RecordFailure(ctx context.Context, upstream string, attempt call.Attempt, cfg config.CooldownConfig) time.Duration {
	if t == nil || upstream == "" || !cfg.EffectiveEnabled() {
		return 0
	}
	reason, mode := classifyCooldownFailure(attempt)
	if reason == "" || mode == cooldownNone {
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

	var dur time.Duration
	switch mode {
	case cooldownImmediateMax:
		entry.failures++
		dur = cfg.MaxDuration
	case cooldownImmediateBackoff:
		entry.failures++
		if attempt.RetryAfter > 0 {
			dur = clampDuration(attempt.RetryAfter, cfg.BaseDuration, cfg.MaxDuration)
		} else {
			dur = backoffDuration(cfg.BaseDuration, cfg.MaxDuration, entry.failures-1)
		}
	case cooldownThreshold:
		entry.failures++
		if entry.failures >= cfg.FailureThreshold {
			dur = backoffDuration(cfg.BaseDuration, cfg.MaxDuration, entry.failures-cfg.FailureThreshold)
		}
	case cooldownFirstOutputThreshold:
		entry.firstOutputFailures++
		if entry.firstOutputFailures >= cfg.FailureThreshold {
			dur = backoffDuration(cfg.BaseDuration, cfg.MaxDuration, entry.firstOutputFailures-cfg.FailureThreshold)
		}
	}

	var writeDur time.Duration
	if dur > 0 {
		until := now.Add(dur)
		if until.After(entry.until) {
			entry.until = until
		}
		writeDur = entry.until.Sub(now)
		entry.checkedAt = now
	}
	t.mu.Unlock()

	if dur <= 0 {
		return 0
	}
	t.metrics.IncUpstreamCooldown(upstream, reason)
	if t.rdb != nil {
		ttlMs := max(writeDur.Milliseconds(), int64(1))
		setCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cooldownRedisTimeout)
		if err := cooldownExtendScript.Run(setCtx, t.rdb, []string{cooldownKeyPrefix + upstream}, ttlMs).Err(); err != nil {
			t.log.Warn("routing cooldown redis write failed (fail-open)", "upstream", upstream, "error", err)
		}
		cancel()
	}
	return dur
}

func classifyCooldownFailure(a call.Attempt) (reason string, mode cooldownMode) {
	if a.Status == call.StatusSucceeded || a.Status == call.StatusClientCanceled || a.Status == call.StatusClientWriteError || a.Status == call.StatusRejected {
		return "", cooldownNone
	}
	if a.HTTPStatus == http.StatusUnauthorized || a.HTTPStatus == http.StatusForbidden {
		return "auth_error", cooldownImmediateMax
	}
	if a.HTTPStatus == http.StatusTooManyRequests || a.RateLimited {
		return "rate_limit", cooldownImmediateBackoff
	}
	if a.HTTPStatus == http.StatusRequestTimeout {
		return "timeout", cooldownThreshold
	}
	if a.HTTPStatus >= 500 {
		return "server_error", cooldownThreshold
	}
	if a.HTTPStatus >= 400 && a.HTTPStatus < 500 {
		return "", cooldownNone
	}
	switch a.Status {
	case call.StatusUpstreamFirstOutputTimeout:
		return "first_output_timeout", cooldownFirstOutputThreshold
	case call.StatusUpstreamIdleTimeout:
		return "timeout", cooldownThreshold
	case call.StatusUpstreamError, call.StatusBrokenStream, call.StatusUpstreamKeyMissing:
		return "transport", cooldownThreshold
	default:
		if a.Retryable() {
			return "transport", cooldownThreshold
		}
		return "", cooldownNone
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
