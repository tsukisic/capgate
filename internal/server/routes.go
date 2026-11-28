package server

import (
	"context"
	"crypto/ed25519"
	"log/slog"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"github.com/tsukisic/gateway/internal/admin"
	"github.com/tsukisic/gateway/internal/admission"
	"github.com/tsukisic/gateway/internal/affinity"
	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/consumerslots"
	"github.com/tsukisic/gateway/internal/delegation"
	"github.com/tsukisic/gateway/internal/entitlement"
	"github.com/tsukisic/gateway/internal/identity"
	"github.com/tsukisic/gateway/internal/ledger"
	"github.com/tsukisic/gateway/internal/metrics"
	"github.com/tsukisic/gateway/internal/observe"
	"github.com/tsukisic/gateway/internal/outbox"
	"github.com/tsukisic/gateway/internal/proxy"
	"github.com/tsukisic/gateway/internal/reconcile"
	"github.com/tsukisic/gateway/internal/route"
	"github.com/tsukisic/gateway/internal/tools/kb"
	"github.com/tsukisic/gateway/internal/upstreamslots"
	"github.com/tsukisic/gateway/internal/wallet"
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
	usageTopic := cfg.Kafka.WithDefaults().UsageTopic
	if multiTenant {
		if asyncSettlement {
			accounting.SetTransactionalSettlementHook(func(tx *gorm.DB, event ledger.SettlementEvent) (ledger.SettlementResult, error) {
				payload := outbox.UsageEvent{
					EventID:         outbox.NewEventID(),
					RequestID:       event.RequestID,
					ConsumerID:      event.ConsumerID,
					Capability:      event.Capability,
					Kind:            event.Kind,
					InputTokens:     event.InputTokens,
					CachedTokens:    event.CachedTokens,
					ReasoningTokens: event.ReasoningTokens,
					OutputTokens:    event.OutputTokens,
					UsageStatus:     event.UsageStatus,
					Cost:            event.Cost,
					FinishedAt:      event.FinishedAt.UTC(),
				}
				if err := outbox.InsertTx(tx, usageTopic, event.ConsumerID, payload); err != nil {
					return ledger.SettlementResult{}, err
				}
				return ledger.SettlementResult{}, nil
			})
		} else {
			accounting.SetTransactionalSettlementHook(func(tx *gorm.DB, event ledger.SettlementEvent) (ledger.SettlementResult, error) {
				res, err := wallet.ChargeTx(tx, event.ConsumerID, event.RequestID, event.Cost)
				if err != nil {
					return ledger.SettlementResult{}, err
				}
				return ledger.SettlementResult{
					Balance: res.Balance,
					Version: res.Version,
					Applied: res.Applied,
				}, nil
			})
		}
		accessHandler := admin.NewAccess(db, log).WithEntitlementTopic(cfg.Kafka.WithDefaults().EntitlementTopic)
		if admitter != nil {
			accounting.SetPostSweepHook(func(ctx context.Context, event ledger.SettlementEvent, res ledger.SettlementResult) {
				settleCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ledger.WriteTimeout)
				defer cancel()
				if asyncSettlement && event.Cost > 0 {
					if _, err := admitter.Finalize(settleCtx, event.ConsumerID, event.RequestID, event.Cost, 0, 0, -1, true); err != nil {
						log.Warn("redis post-sweep finalize failed", "request_id", event.RequestID, "consumer_id", event.ConsumerID, "error", err)
					}
					return
				}
				var bal, ver int64
				if res.Applied {
					bal, ver = res.Balance, res.Version
				}
				if err := admitter.Settle(settleCtx, event.ConsumerID, []string{event.RequestID}, bal, ver); err != nil {
					log.Warn("redis post-sweep settle failed", "request_id", event.RequestID, "consumer_id", event.ConsumerID, "error", err)
				}
			})
			accessHandler.WithTopUpHook(func(ctx context.Context, res wallet.TopUpResult) {
				refreshCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ledger.WriteTimeout)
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
