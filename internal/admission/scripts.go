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
	opts.ContextTimeoutEnabled = true
	return redis.NewClient(opts), nil
}
