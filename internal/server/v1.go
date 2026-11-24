package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/gateway/internal/call"
	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/consumerslots"
	"github.com/tsukisic/gateway/internal/entitlement"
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
	slots      consumerslots.ConsumerSlots
}

func NewV1(log *slog.Logger, routes *route.Router, forwarder *proxy.Proxy, accounting *ledger.Ledger) *V1 {
	return &V1{log: log, routes: routes, forwarder: forwarder, accounting: accounting}
}

func (v *V1) WithConsumerSlots(slots consumerslots.ConsumerSlots) *V1 {
	v.slots = slots
	return v
}

func (v *V1) Register(r *gin.RouterGroup) {
	r.Use(v.attributeCaller)
	v.registerModels(r)
	v.registerChat(r)
	v.registerResponses(r)
	v.registerEmbeddings(r)
	v.registerRerank(r)
}

func (v *V1) registerModels(r *gin.RouterGroup) {
	r.GET("/models", func(c *gin.Context) {
		access := entitlement.FromContext(c.Request.Context())
		models := make([]map[string]string, 0)
		for _, name := range v.routes.Names() {
			if access != nil && !access.AllowsCapability(name) {
				continue
			}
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
		capability, ok := v.routes.Lookup(request.IR.Model)
		if !ok {
			protocol.WriteError(c.Writer, http.StatusNotFound, "model_not_found", "model_not_found")
			return
		}
		ctx := c.Request.Context()
		access := entitlement.FromContext(ctx)
		if access != nil && !access.AllowsCapability(request.IR.Model) {
			protocol.WriteError(c.Writer, http.StatusForbidden, "forbidden", "capability is not allowed by the consumer plan")
			return
		}
		if kind := config.KindForProtocol(request.Protocol); capability.Kind != kind {
			message := fmt.Sprintf("capability %q has kind %q, this endpoint requires %q", request.IR.Model, capability.Kind, kind)
			protocol.WriteError(c.Writer, http.StatusBadRequest, "capability_kind_mismatch", message)
			return
		}
		if access != nil && v.slots != nil {
			release, ok := v.slots.TryAcquire(ctx, access.SlotKey, access.SlotLimit)
			if !ok {
				protocol.WriteError(c.Writer, http.StatusTooManyRequests, "consumer_concurrency", "consumer concurrency limit exceeded")
				return
			}
			defer release()
		}
		price := capability.Price
		invocation := call.Call{
			ID: requestid.FromContext(ctx), Protocol: request.Protocol,
			Capability: request.IR.Model, Stream: request.IR.Stream, StartedAt: time.Now(),
		}
		if err := v.accounting.Start(ctx, invocation, identity.FromContext(ctx), c.GetHeader("X-Client"), resolveTraceID(c.Request)); err != nil {
			v.log.Error("ledger start", "request_id", invocation.ID, "error", err)
			protocol.WriteError(c.Writer, http.StatusServiceUnavailable, "ledger_unavailable", "ledger_unavailable")
			return
		}
		outcome := v.forwarder.DispatchCandidates(c.Writer, c.Request, invocation, capability.Candidates, request)
		if err := v.accounting.Finish(invocation, outcome, price); err != nil {
			v.log.Error("ledger finish", "request_id", invocation.ID, "error", err)
		}
		v.log.InfoContext(context.WithoutCancel(ctx), "call", "request_id", invocation.ID, "capability", invocation.Capability, "status", outcome.RequestStatus())
	}
}
