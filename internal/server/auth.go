package server

import (
	"database/sql"
	"errors"
	"log/slog"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/gateway/internal/delegation"
	"github.com/tsukisic/gateway/internal/entitlement"
	"github.com/tsukisic/gateway/internal/identity"
	"github.com/tsukisic/gateway/internal/ledger"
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

// verifyServiceDelegation enforces dual-credential verification (service bearer
// + EdDSA X-On-Behalf-Of) in api_key mode and rejects X-On-Behalf-Of from
// non-service callers. The v1.0 parent-ID fallback stays in single_user mode.
func verifyServiceDelegation(verifier *delegation.Verifier, db *gorm.DB, accounting *ledger.Ledger, log *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx := c.Request.Context()
		principal := identity.FromContext(ctx)
		tokens := c.Request.Header.Values(delegation.HeaderOnBehalfOf)
		if principal.Kind != identity.KindService {
			if len(tokens) > 0 {
				protocol.WriteError(c.Writer, http.StatusUnauthorized, "invalid_delegation", "X-On-Behalf-Of requires a service identity")
				c.Abort()
			}
			return
		}
		if verifier == nil || len(tokens) != 1 || tokens[0] == "" {
			protocol.WriteError(c.Writer, http.StatusUnauthorized, "invalid_delegation", "service callbacks require a valid X-On-Behalf-Of delegation token")
			c.Abort()
			return
		}
		claims, err := verifier.Verify(tokens[0])
		if err != nil || claims.Audience != principal.CallerID {
			protocol.WriteError(c.Writer, http.StatusUnauthorized, "invalid_delegation", "invalid delegation token")
			c.Abort()
			return
		}
		if parents := c.Request.Header.Values("X-Parent-Request-Id"); len(parents) > 0 {
			if len(parents) != 1 || parents[0] != claims.RequestID {
				protocol.WriteError(c.Writer, http.StatusUnauthorized, "invalid_delegation", "parent request ID does not match delegation token")
				c.Abort()
				return
			}
		}
		project, consumer, err := accounting.Owner(ctx, claims.RequestID)
		if err != nil {
			if errors.Is(err, ledger.ErrNotFound) {
				protocol.WriteError(c.Writer, http.StatusUnauthorized, "invalid_delegation", "parent request not found")
			} else {
				log.Error("delegation parent lookup", "request_id", requestid.FromContext(ctx), "error", err)
				protocol.WriteError(c.Writer, http.StatusServiceUnavailable, "ledger_unavailable", "ledger_unavailable")
			}
			c.Abort()
			return
		}
		if project != claims.ProjectID || consumer != claims.Subject {
			protocol.WriteError(c.Writer, http.StatusUnauthorized, "invalid_delegation", "delegation does not match parent request owner")
			c.Abort()
			return
		}
		planID, snapshot, err := entitlement.LoadDelegated(
			ctx, db, claims.ProjectID, claims.Subject,
			claims.PermVersion.Consumer, claims.PermVersion.Plan,
			principal.CallerID, claims.Caps,
		)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				protocol.WriteError(c.Writer, http.StatusUnauthorized, "invalid_delegation", "delegated consumer is disabled or permissions changed")
				c.Abort()
				return
			}
			log.Error("load delegated entitlement", "request_id", requestid.FromContext(ctx), "error", err)
			protocol.WriteError(c.Writer, http.StatusServiceUnavailable, "entitlement_unavailable", "entitlement_unavailable")
			c.Abort()
			return
		}
		rid := claims.RequestID
		principal.ProjectID = claims.ProjectID
		principal.ConsumerID = claims.Subject
		principal.PlanID = planID
		principal.ConsumerVersion = claims.PermVersion.Consumer
		principal.PlanVersion = claims.PermVersion.Plan
		principal.ParentRequestID = &rid
		ctx = identity.WithContext(ctx, principal)
		ctx = entitlement.WithContext(ctx, snapshot)
		ctx = withDelegatedTrace(ctx, claims.TraceID)
		c.Request = c.Request.WithContext(ctx)
	}
}

func loadEntitlement(db *gorm.DB, log *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx := c.Request.Context()
		if entitlement.FromContext(ctx) != nil {
			return
		}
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
