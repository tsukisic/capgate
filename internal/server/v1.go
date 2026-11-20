package server

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/gateway/internal/call"
	"github.com/tsukisic/gateway/internal/identity"
	"github.com/tsukisic/gateway/internal/ledger"
	"github.com/tsukisic/gateway/internal/protocol"
	"github.com/tsukisic/gateway/internal/proxy"
	"github.com/tsukisic/gateway/internal/requestid"
	"github.com/tsukisic/gateway/internal/route"
)

const maxRequestBytes = 32 * 1024 * 1024

type V1 struct {
	log        *slog.Logger
	routes     *route.Router
	forwarder  *proxy.Proxy
	accounting *ledger.Ledger
}

func NewV1(log *slog.Logger, routes *route.Router, forwarder *proxy.Proxy, accounting *ledger.Ledger) *V1 {
	return &V1{log: log, routes: routes, forwarder: forwarder, accounting: accounting}
}

func (v *V1) RegisterModels(r *gin.RouterGroup) {
	r.GET("/models", func(c *gin.Context) {
		models := make([]map[string]string, 0)
		for _, name := range v.routes.Names() {
			models = append(models, map[string]string{"id": name, "object": "model", "owned_by": "gateway"})
		}
		c.JSON(http.StatusOK, gin.H{"object": "list", "data": models})
	})
}

func (v *V1) handleCall(parse func([]byte) (proxy.Request, string, error)) gin.HandlerFunc {
	return func(c *gin.Context) {
		body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, maxRequestBytes))
		if err != nil {
			status, code := http.StatusBadRequest, "invalid_request"
			if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
				status, code = http.StatusRequestEntityTooLarge, "request_too_large"
			}
			protocol.WriteError(c.Writer, status, code, err.Error())
			return
		}
		request, code, err := parse(body)
		if err != nil {
			protocol.WriteError(c.Writer, http.StatusBadRequest, code, err.Error())
			return
		}
		candidates := v.routes.Candidates(request.IR.Model)
		if len(candidates) == 0 {
			protocol.WriteError(c.Writer, http.StatusNotFound, "model_not_found", "model_not_found")
			return
		}
		ctx := c.Request.Context()
		invocation := call.Call{
			ID: requestid.FromContext(ctx), Protocol: request.Protocol,
			Capability: request.IR.Model, Stream: request.IR.Stream, StartedAt: time.Now(),
		}
		if err := v.accounting.Start(ctx, invocation, identity.FromContext(ctx), c.GetHeader("X-Client"), c.GetHeader("X-Trace-Id")); err != nil {
			v.log.Error("ledger start", "request_id", invocation.ID, "error", err)
			protocol.WriteError(c.Writer, http.StatusServiceUnavailable, "ledger_unavailable", "ledger_unavailable")
			return
		}
		outcome := v.forwarder.DispatchCandidates(c.Writer, c.Request, invocation, candidates, request)
		if err := v.accounting.Finish(invocation, outcome); err != nil {
			v.log.Error("ledger finish", "request_id", invocation.ID, "error", err)
		}
		v.log.InfoContext(context.WithoutCancel(ctx), "call", "request_id", invocation.ID, "capability", invocation.Capability, "status", outcome.RequestStatus())
	}
}
