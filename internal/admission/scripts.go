// Package admission implements Redis Lua atomic admission control, lease renewal
// with lease-loss cancellation, pragmatic wallet cold loading, and settlement helpers.
package admission

import (
	_ "embed"
	"fmt"

	"github.com/redis/go-redis/v9"
	"github.com/tsukisic/capgate/internal/config"
)

var (
	//go:embed lua/admit.lua
	admitLua string
	//go:embed lua/load_wallet.lua
	loadWalletLua string
	//go:embed lua/upstream_acquire.lua
	upstreamAcquireLua string
	//go:embed lua/renew.lua
	renewLua string
	//go:embed lua/release.lua
	releaseLua string
	//go:embed lua/finalize.lua
	finalizeLua string
	//go:embed lua/settle.lua
	settleLua string

	scriptAdmit           = redis.NewScript(admitLua)
	scriptLoadWallet      = redis.NewScript(loadWalletLua)
	scriptUpstreamAcquire = redis.NewScript(upstreamAcquireLua)
	scriptRenew           = redis.NewScript(renewLua)
	scriptRelease         = redis.NewScript(releaseLua)
	scriptFinalize        = redis.NewScript(finalizeLua)
	scriptSettle          = redis.NewScript(settleLua)
)

// ConsumerLeaseKey returns the Redis key for a consumer or service concurrency ZSET.
func ConsumerLeaseKey(cid string) string { return "lease:c:{" + cid + "}" }

// RateLimitKey returns the Redis key for a consumer's TPM token bucket hash.
func RateLimitKey(cid string) string { return "rl:{" + cid + "}" }

// WalletKey returns the Redis key for a consumer's wallet snapshot hash.
func WalletKey(cid string) string { return "wal:{" + cid + "}" }

// SettledKey returns the Redis ZSET key recording recently settled/released request IDs
// for a consumer (member=request_id, score=expires_at_ms) to block late admit or cold-load resurrection.
func SettledKey(cid string) string { return "settled:{" + cid + "}" }

// WalletVersionKey returns the Redis hash key tracking the highest settled/refreshed
// (balance, version) watermark for a consumer so cold loads never install stale balances.
func WalletVersionKey(cid string) string { return "walver:{" + cid + "}" }

// TPMAdjustKey returns the short-lived per-request Redis key guarding at-most-once TPM
// adjustment independently of whether p:<rid> was already settled.
func TPMAdjustKey(cid, rid string) string { return "tpmadj:{" + cid + "}:" + rid }

// UpstreamLeaseKey returns the Redis key for an upstream account concurrency ZSET.
func UpstreamLeaseKey(uid string) string { return "lease:up:{" + uid + "}" }

// NewRedisClient dials a configured Redis URL with explicit timeouts.
func NewRedisClient(cfg config.RedisConfig) (*redis.Client, error) {
	cfg = cfg.WithDefaults()
	opts, err := redis.ParseURL(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("redis.url: %w", err)
	}
	opts.DialTimeout = cfg.DialTimeout
	opts.ReadTimeout = cfg.ReadTimeout
	opts.WriteTimeout = cfg.WriteTimeout
	if cfg.PoolSize > 0 {
		opts.PoolSize = cfg.PoolSize
	}
	opts.ContextTimeoutEnabled = true
	return redis.NewClient(opts), nil
}
