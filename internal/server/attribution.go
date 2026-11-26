package server

import (
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/gateway/internal/delegation"
	"github.com/tsukisic/gateway/internal/identity"
	"github.com/tsukisic/gateway/internal/ledger"
	"github.com/tsukisic/gateway/internal/protocol"
	"github.com/tsukisic/gateway/internal/requestid"
)

func (v *V1) attributeCaller(c *gin.Context) {
	ctx := c.Request.Context()
	principal := identity.FromContext(ctx)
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
	if len(parents) != 1 || parents[0] == "" {
		protocol.WriteError(c.Writer, http.StatusBadRequest, "invalid_parent_request", "X-Parent-Request-Id must contain one parent request ID")
		c.Abort()
		return
	}
	project, consumer, parentTrace, err := v.accounting.OwnerWithTrace(ctx, parents[0])
	if err != nil {
		if errors.Is(err, ledger.ErrNotFound) {
			protocol.WriteError(c.Writer, http.StatusBadRequest, "invalid_parent_request", "parent request not found")
		} else {
			v.log.Error("ledger parent lookup", "request_id", requestid.FromContext(ctx), "error", err)
			protocol.WriteError(c.Writer, http.StatusServiceUnavailable, "ledger_unavailable", "ledger_unavailable")
		}
		c.Abort()
		return
	}
	principal.ProjectID = project
	principal.ConsumerID = consumer
	principal.ParentRequestID = &parents[0]
	ctx = identity.WithContext(ctx, principal)
	if parentTrace != "" {
		ctx = withDelegatedTrace(ctx, parentTrace)
	}
	c.Request = c.Request.WithContext(ctx)
}
