package server

import (
	"crypto/ed25519"
	"log/slog"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/gateway/internal/admin"
	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/consumerslots"
	"github.com/tsukisic/gateway/internal/delegation"
	"github.com/tsukisic/gateway/internal/identity"
	"github.com/tsukisic/gateway/internal/ledger"
	"github.com/tsukisic/gateway/internal/proxy"
	"github.com/tsukisic/gateway/internal/route"
	"github.com/tsukisic/gateway/internal/tools/kb"
	"github.com/tsukisic/gateway/internal/upstreamslots"
	"github.com/tsukisic/gateway/internal/wallet"
	"gorm.io/gorm"
)

func RegisterRoutes(router *gin.Engine, cfg config.Config, db *gorm.DB, knowledge *kb.Client, accounting *ledger.Ledger, log *slog.Logger) {
	var client identity.Resolver = identity.DefaultResolver{StaticToken: cfg.Auth.StaticToken}
	var modelCaller identity.Resolver = identity.DefaultResolver{
		StaticToken: cfg.Auth.StaticToken, KBServiceToken: cfg.Auth.KBServiceToken,
	}
	adminAuth := Authenticate(client)
	multiTenant := cfg.Auth.Mode == config.AuthAPIKey
	var signer *delegation.Signer
	var verifier *delegation.Verifier
	var slots consumerslots.ConsumerSlots
	if multiTenant {
		client = identity.APIKeyResolver{DB: db}
		modelCaller = identity.APIKeyResolver{DB: db, KBServiceToken: cfg.Auth.KBServiceToken}
		adminAuth = authenticateAdmin(cfg.Auth.AdminToken)
		slots = consumerslots.New()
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
	RegisterAdmin(management, admin.New(accounting, cfg, log))
	kbRoutes := router.Group("/api/kb", Authenticate(client))
	mcpRoutes := router.Group("/mcp", Authenticate(client))
	v1Routes := router.Group("/v1", Authenticate(modelCaller))
	if multiTenant {
		accounting.SetSettlementHook(func(tx *gorm.DB, event ledger.SettlementEvent) error {
			_, err := wallet.ChargeTx(tx, event.ConsumerID, event.RequestID, event.Cost)
			return err
		})
		RegisterAdminAccess(management, admin.NewAccess(db, log))
		load := loadEntitlement(db, log)
		kbRoutes.Use(load)
		mcpRoutes.Use(load)
		v1Routes.Use(verifyServiceDelegation(verifier, db, accounting, log), load)
	}
	registerKB(kbRoutes, knowledge, accounting, log, signer, slots)
	registerMCP(mcpRoutes, knowledge, accounting, log, signer, slots)
	NewV1(log, route.New(cfg), proxy.New(upstreamslots.New(cfg.Upstreams)), accounting).WithConsumerSlots(slots).Register(v1Routes)
}
