package server

import (
	"log/slog"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/gateway/internal/admin"
	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/identity"
	"github.com/tsukisic/gateway/internal/ledger"
	"github.com/tsukisic/gateway/internal/proxy"
	"github.com/tsukisic/gateway/internal/route"
	"github.com/tsukisic/gateway/internal/tools/kb"
	"github.com/tsukisic/gateway/internal/upstreamslots"
	"gorm.io/gorm"
)

func RegisterRoutes(router *gin.Engine, cfg config.Config, db *gorm.DB, knowledge *kb.Client, accounting *ledger.Ledger, log *slog.Logger) {
	var client identity.Resolver = identity.DefaultResolver{StaticToken: cfg.Auth.StaticToken}
	var modelCaller identity.Resolver = identity.DefaultResolver{
		StaticToken: cfg.Auth.StaticToken, KBServiceToken: cfg.Auth.KBServiceToken,
	}
	adminAuth := Authenticate(client)
	multiTenant := cfg.Auth.Mode == config.AuthAPIKey
	if multiTenant {
		client = identity.APIKeyResolver{DB: db}
		modelCaller = identity.APIKeyResolver{DB: db, KBServiceToken: cfg.Auth.KBServiceToken}
		adminAuth = authenticateAdmin(cfg.Auth.AdminToken)
	}

	management := router.Group("/admin", adminAuth)
	RegisterAdmin(management, admin.New(accounting, cfg, log))
	kbRoutes := router.Group("/api/kb", Authenticate(client))
	mcpRoutes := router.Group("/mcp", Authenticate(client))
	v1Routes := router.Group("/v1", Authenticate(modelCaller))
	if multiTenant {
		RegisterAdminAccess(management, admin.NewAccess(db, log))
		kbRoutes.Use(blockTenantKB)
		load := loadEntitlement(db, log)
		mcpRoutes.Use(load)
		v1Routes.Use(requireServiceDelegation, load)
	}
	RegisterKB(kbRoutes, knowledge, accounting, log)
	RegisterMCP(mcpRoutes, knowledge, accounting, log)
	NewV1(log, route.New(cfg), proxy.New(upstreamslots.New(cfg.Upstreams)), accounting).Register(v1Routes)
}
