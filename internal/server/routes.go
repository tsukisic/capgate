package server

import (
	"context"
	"crypto/ed25519"
	"log/slog"
	"sync"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"github.com/tsukisic/capgate/internal/admin"
	"github.com/tsukisic/capgate/internal/admission"
	"github.com/tsukisic/capgate/internal/affinity"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/consumerslots"
	"github.com/tsukisic/capgate/internal/delegation"
	"github.com/tsukisic/capgate/internal/entitlement"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/mcproxy"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/observe"
	"github.com/tsukisic/capgate/internal/pg"
	"github.com/tsukisic/capgate/internal/proxy"
	"github.com/tsukisic/capgate/internal/route"
	"github.com/tsukisic/capgate/internal/settlement"
	"github.com/tsukisic/capgate/internal/tools/kb"
	"github.com/tsukisic/capgate/internal/upstreamslots"
	"github.com/tsukisic/capgate/internal/wallet"
	"gorm.io/gorm"
)

// Options configures optional distributed dependencies for RegisterRoutesWithOptions.
type Options struct {
	Redis            *redis.Client
	Metrics          *metrics.Metrics
	APIKeyCache      *identity.APIKeyCache
	EntitlementCache *entitlement.Cache
	MCPManager       *mcproxy.Manager
	RPMLimiter       *RPMLimiter
}

// RegisterRoutes registers all HTTP routes and returns an idempotent cleanup
// function that closes any MCP manager created internally by the router.
func RegisterRoutes(router *gin.Engine, cfg config.Config, db *gorm.DB, knowledge *kb.Client, accounting *ledger.Ledger, log *slog.Logger) func() {
	return RegisterRoutesWithOptions(router, cfg, db, knowledge, accounting, log, Options{})
}

// RegisterRoutesWithOptions registers all HTTP routes and returns an idempotent
// cleanup function. It closes the MCP manager only when this call created it;
// a manager supplied through opts.MCPManager remains owned by the caller.
func RegisterRoutesWithOptions(router *gin.Engine, cfg config.Config, db *gorm.DB, knowledge *kb.Client, accounting *ledger.Ledger, log *slog.Logger, opts Options) func() {
	_, cleanup := registerRoutesWithOptions(router, cfg, db, knowledge, accounting, log, opts)
	return cleanup
}

func registerRoutesWithOptions(router *gin.Engine, cfg config.Config, db *gorm.DB, knowledge *kb.Client, accounting *ledger.Ledger, log *slog.Logger, opts Options) (*mcproxy.Manager, func()) {
	var (
		client      identity.Resolver
		modelCaller identity.Resolver
		signer      *delegation.Signer
		verifier    *delegation.Verifier
		slots       consumerslots.ConsumerSlots
		admitter    *admission.Admission
		entCache    *entitlement.Cache
	)

	if opts.Redis != nil {
		admitter = admission.New(opts.Redis, db, cfg.Redis, opts.Metrics, log)
		redisCfg := cfg.Redis.WithDefaults()
		wmTTL := entitlement.WatermarkTTL(redisCfg.EntitlementL2TTL, redisCfg.NegativeKeyTTL, redisCfg.PGFallbackTimeout)
		keyCache := opts.APIKeyCache
		if keyCache == nil {
			keyCache = identity.NewAPIKeyCache(db, opts.Redis, identity.KeyCacheConfig{
				L1TTL:                 redisCfg.EntitlementL1TTL,
				L2TTL:                 redisCfg.EntitlementL2TTL,
				NegativeKeyTTL:        redisCfg.NegativeKeyTTL,
				NegativeKeyMaxEntries: redisCfg.NegativeKeyMaxEntries,
				PGFallbackTimeout:     redisCfg.PGFallbackTimeout,
				WatermarkTTL:          wmTTL,
			}, opts.Metrics)
		}
		client = keyCache.Resolver("")
		modelCaller = keyCache.Resolver(cfg.Auth.KBServiceToken)
		entCache = opts.EntitlementCache
		if entCache == nil {
			entCache = entitlement.NewCache(db, opts.Redis, entitlement.CacheConfig{
				L1TTL:             redisCfg.EntitlementL1TTL,
				L1Size:            redisCfg.EntitlementL1Size,
				L2TTL:             redisCfg.EntitlementL2TTL,
				PGFallbackTimeout: redisCfg.PGFallbackTimeout,
				WatermarkTTL:      wmTTL,
			}, opts.Metrics)
		}
		slots = admitter.ConsumerSlots()
	} else {
		client = identity.APIKeyResolver{DB: db}
		modelCaller = identity.APIKeyResolver{DB: db, KBServiceToken: cfg.Auth.KBServiceToken}
		slots = consumerslots.New()
	}

	adminAuth := authenticateAdmin(cfg.Auth.AdminToken)
	if len(cfg.Auth.Delegation.PrivateKey) == ed25519.PrivateKeySize {
		var err error
		signer, err = delegation.NewSigner(cfg.Auth.Delegation.KeyID, cfg.Auth.Delegation.PrivateKey)
		if err != nil {
			log.Error("initialize delegation signer", "error", err)
		}
		if pub, ok := cfg.Auth.Delegation.PrivateKey.Public().(ed25519.PublicKey); ok {
			verifier, err = delegation.NewVerifier(cfg.Auth.Delegation.KeyID, pub, cfg.Auth.Delegation.OldPublicKeys)
			if err != nil {
				log.Error("initialize delegation verifier", "error", err)
			}
		}
	}

	management := router.Group("/admin", adminAuth)
	RegisterAdmin(management, admin.New(accounting, cfg, log).WithDB(db))
	kbRoutes := router.Group("/api/kb", Authenticate(client))
	mcpRoutes := router.Group("/mcp", Authenticate(client))
	v1Routes := router.Group("/v1", Authenticate(modelCaller))

	// Install the settlement hook so the winning terminal transition and its outbox event commit together.
	settlement.ConfigureLedger(accounting, admitter, cfg, log)
	accessHandler := admin.NewAccess(db, log).
		WithEntitlementTopic(cfg.Kafka.WithDefaults().EntitlementTopic).
		WithUsageTopic(cfg.Kafka.WithDefaults().UsageTopic)
	if admitter != nil {
		accessHandler.WithTopUpHook(func(ctx context.Context, res wallet.TopUpResult) {
			refreshCtx, cancel := pg.DetachedTimeout(ctx, ledger.WriteTimeout)
			defer cancel()
			if err := admitter.RefreshBalance(refreshCtx, res.ConsumerID, res.Balance, res.Version); err != nil {
				log.Warn("redis topup balance refresh failed", "consumer_id", res.ConsumerID, "error", err)
			}
		})
	}
	RegisterAdminAccess(management, accessHandler)
	load := loadEntitlementWithCache(db, entCache, log)
	kbRoutes.Use(load)
	mcpRoutes.Use(load)
	v1Routes.Use(verifyServiceDelegation(verifier, db, accounting, log), load)

	registerKB(kbRoutes, knowledge, accounting, log, signer, slots)
	recorder := observe.NewRecorder(db, log)
	mcpManager := opts.MCPManager
	var ownedMCPManager *mcproxy.Manager
	if mcpManager == nil && len(cfg.MCPUpstreams) > 0 {
		mcpManager = mcproxy.New(cfg.MCPUpstreams, log)
		ownedMCPManager = mcpManager
	}
	registerMCPWithOptions(mcpRoutes, knowledge, accounting, log, mcpOptions{
		signer:            signer,
		slots:             slots,
		admitter:          admitter,
		observer:          recorder,
		metrics:           opts.Metrics,
		mcpManager:        mcpManager,
		onDemandThreshold: cfg.MCP.EffectiveOnDemandThreshold(),
	})

	proxyCfg := cfg.Proxy.WithDefaults()
	forwarder := proxy.New(upstreamslots.New(cfg.Upstreams)).
		WithFirstOutputTimeout(proxyCfg.FirstOutputTimeout).
		WithMaxIdleConnsPerHost(proxyCfg.MaxIdleConnsPerHost)
	if admitter != nil {
		forwarder.WithLeaseSlots(admitter.UpstreamSlots(cfg.Upstreams))
	}
	affinityStore := affinity.New(opts.Redis, affinity.Config{}, log)
	routerEngine := route.New(cfg).WithCooldown(opts.Redis, opts.Metrics, log)
	v1 := NewV1(log, routerEngine, forwarder, accounting).
		WithConsumerSlots(slots).
		WithObserver(recorder).
		WithAffinity(affinityStore).
		WithMetrics(opts.Metrics)
	if admitter != nil {
		v1.WithAdmission(admitter)
	}
	rpmLimiter := opts.RPMLimiter
	if rpmLimiter == nil && cfg.Admission.RPM > 0 {
		rpmLimiter = NewRPMLimiter(cfg.Admission.RPM, cfg.Admission.RPMBurst)
	}
	if rpmLimiter != nil {
		v1.WithRPMLimiter(rpmLimiter)
	}
	v1.Register(v1Routes)

	var cleanupOnce sync.Once
	cleanup := func() {
		cleanupOnce.Do(func() {
			if ownedMCPManager != nil {
				ownedMCPManager.Close()
			}
		})
	}
	return mcpManager, cleanup
}
