package server

import (
	"database/sql"
	"errors"
	"log/slog"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/gateway/internal/entitlement"
	"github.com/tsukisic/gateway/internal/identity"
	"github.com/tsukisic/gateway/internal/protocol"
	"github.com/tsukisic/gateway/internal/requestid"
	"gorm.io/gorm"
)

func Authenticate(resolver identity.Resolver) gin.HandlerFunc {
	return func(c *gin.Context) {
		principal, ok := resolver.Resolve(c.Request)
		if !ok {
			c.AbortWithStatus(http.StatusUnauthorized)
			return
		}
		c.Request = c.Request.WithContext(identity.WithContext(c.Request.Context(), principal))
		c.Next()
	}
}

func authenticateAdmin(token string) gin.HandlerFunc {
	return func(c *gin.Context) {
		if !identity.MatchesBearer(c.Request, token) {
			c.AbortWithStatus(http.StatusUnauthorized)
		}
	}
}

// requireServiceDelegation recognizes the service credential at /v1, but holds
// service callbacks until delegation is implemented. The v1.0 parent-ID path
// remains available only in single_user mode.
func requireServiceDelegation(c *gin.Context) {
	if identity.FromContext(c.Request.Context()).Kind == identity.KindService {
		protocol.WriteError(c.Writer, http.StatusUnauthorized, "invalid_delegation", "service callbacks require delegated authorization")
		c.Abort()
	}
}

func loadEntitlement(db *gorm.DB, log *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx := c.Request.Context()
		snapshot, err := entitlement.Load(ctx, db, identity.FromContext(ctx))
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				c.AbortWithStatus(http.StatusUnauthorized)
				return
			}
			log.Error("load entitlement", "request_id", requestid.FromContext(ctx), "error", err)
			c.AbortWithStatus(http.StatusServiceUnavailable)
			return
		}
		c.Request = c.Request.WithContext(entitlement.WithContext(ctx, snapshot))
	}
}

// Both KB surfaces share the rollout gate until every KB RPC checks project
// and document ACLs. Keep the plan and grant checks when removing this gate.
func tenantKBRestriction(multiTenant bool) string {
	if multiTenant {
		return "knowledge operations in api_key mode require KB RPC access controls"
	}
	return ""
}

func blockTenantKB(c *gin.Context) {
	if reason := tenantKBRestriction(true); reason != "" {
		c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": reason})
	}
}
