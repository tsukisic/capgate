package server

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/capgate/internal/delegation"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/protocol"
)

// attributeCaller enforces that non-service callers never spoof delegation or
// parent-request headers, and that service callers arrive with a verified
// single-hop delegation context (set by verifyServiceDelegation).
func (v *V1) attributeCaller(c *gin.Context) {
	principal := identity.FromContext(c.Request.Context())
	if principal.ParentRequestID != nil {
		return
	}
	parents := c.Request.Header.Values("X-Parent-Request-Id")
	if principal.CallerID != identity.KBCallerID {
		if len(c.Request.Header.Values(delegation.HeaderOnBehalfOf)) != 0 {
			protocol.WriteError(c.Writer, http.StatusUnauthorized, "invalid_delegation", "X-On-Behalf-Of requires a service identity")
			c.Abort()
			return
		}
		if len(parents) != 0 {
			protocol.WriteError(c.Writer, http.StatusBadRequest, "invalid_parent_request", "X-Parent-Request-Id requires a service identity")
			c.Abort()
		}
		return
	}
	protocol.WriteError(c.Writer, http.StatusUnauthorized, "invalid_delegation", "service callbacks require a valid X-On-Behalf-Of delegation token")
	c.Abort()
}
