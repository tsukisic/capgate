package server

import (
	"context"
	"crypto/ed25519"
	"log/slog"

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
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/observe"
	"github.com/tsukisic/capgate/internal/pg"
	"github.com/tsukisic/capgate/internal/proxy"
	"github.com/tsukisic/capgate/internal/reconcile"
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
}

func RegisterRoutes(router *gin.Engine, cfg config.Config, db *gorm.DB, knowledge *kb.Client, accounting *ledger.Ledger, log *slog.Logger) {
	RegisterRoutesWithOptions(router, cfg, db, knowledge, accounting, log, Options{})
}

func RegisterRoutesWithOptions(router *gin.Engine, cfg config.Config, db *gorm.DB, knowledge *kb.Client, accounting *ledger.Ledger, log *slog.Logger, opts Options) {
	var client identity.Resolver = identity.DefaultResolver{StaticToken: cfg.Auth.StaticToken}
	var modelCaller identity.Resolver = identity.DefaultResolver{
		StaticToken: cfg.Auth.StaticToken, KBServiceToken: cfg.Auth.KBServiceToken,
	}
	adminAuth := Authenticate(client)
	multiTenant := cfg.Auth.Mode == config.AuthAPIKey
	var signer *delegation.Signer
	var verifier *delegation.Verifier
	var slots consumerslots.ConsumerSlots
	var admitter *admission.Admission
	var entCache *entitlement.Cache

	if opts.Redis != nil {
		admitter = admission.New(opts.Redis, db, cfg.Redis, opts.Metrics, log)
	}

	if multiTenant {
		if opts.Redis != nil {
			redisCfg := cfg.Redis.WithDefaults()
			wmTTL := entitlement.WatermarkTTL(redisCfg.EntitlementL2TTL, redisCfg.NegativeKeyTTL, redisCfg.PGFallbackTimeout)
			keyCache := opts.APIKeyCache
			if keyCache == nil {
				keyCache = identity.NewAPIKeyCache(db, opts.Redis, identity.KeyCacheConfig{
					L1TTL:                 redisCfg.EntitlementL1TTL,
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
		adminAuth = authenticateAdmin(cfg.Auth.AdminToken)
		if len(cfg.Auth.Delegation.PrivateKey) == ed25519.PrivateKeySize {
			var err error
			signer, err = delegation.NewSigner(cfg.Auth.Delegation.KeyID, cfg.Auth.Delegation.PrivateKey)
			if err != nil {
				log.Error("initialize delegation signer", "error", err)
			}
			pub, ok := cfg.Auth.Delegation.PrivateKey.Public().(ed25519.PublicKey)
			if ok {
				verifier, err = delegation.NewVerifier(cfg.Auth.Delegation.KeyID, pub, cfg.Auth.Delegation.OldPublicKeys)
				if err != nil {
					log.Error("initialize delegation verifier", "error", err)
				}
			}
		}
	}

	management := router.Group("/admin", adminAuth)
	reconciler := reconcile.New(db, opts.Redis, admitter, reconcile.Config{}, log)
	RegisterAdmin(management, admin.New(accounting, cfg, log).WithReconciler(reconciler))
	kbRoutes := router.Group("/api/kb", Authenticate(client))
	mcpRoutes := router.Group("/mcp", Authenticate(client))
	v1Routes := router.Group("/v1", Authenticate(modelCaller))
	asyncSettlement := cfg.Settlement.EffectiveMode() == config.SettlementAsync
	if multiTenant {
		settlement.ConfigureLedger(accounting, admitter, cfg, log)
		accessHandler := admin.NewAccess(db, log).WithEntitlementTopic(cfg.Kafka.WithDefaults().EntitlementTopic)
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
	}
	registerKB(kbRoutes, knowledge, accounting, log, signer, slots)
	recorder := observe.NewRecorder(db, log)
	registerMCP(mcpRoutes, knowledge, accounting, log, signer, slots, recorder, opts.Metrics)

	forwarder := proxy.New(upstreamslots.New(cfg.Upstreams))
	if admitter != nil {
		forwarder.WithLeaseSlots(admitter.UpstreamSlots(cfg.Upstreams))
	}
	affinityStore := affinity.New(opts.Redis, affinity.Config{}, log)
	v1 := NewV1(log, route.New(cfg), forwarder, accounting).
		WithConsumerSlots(slots).
		WithObserver(recorder).
		WithAffinity(affinityStore).
		WithMetrics(opts.Metrics)
	if multiTenant && admitter != nil {
		v1.WithAdmission(admitter).WithAsyncSettlement(asyncSettlement)
	}
	v1.Register(v1Routes)
}
