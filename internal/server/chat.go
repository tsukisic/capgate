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
	"github.com/tsukisic/gateway/internal/protocol/chat"

	"github.com/tsukisic/gateway/internal/proxy"
	"github.com/tsukisic/gateway/internal/route"

	"github.com/tsukisic/gateway/internal/protocol"
)

const MaxRequestBytes = 32 * 1024 * 1024

func RegisterChat(r *gin.RouterGroup, log *slog.Logger, routes *route.Router, forwarder *proxy.Proxy, accounting *ledger.Ledger) {
	RegisterResponses(r, log, routes, forwarder, accounting)
	r.GET("/models", func(c *gin.Context) {
		models := make([]map[string]string, 0)
		for _, name := range routes.Names() {
			models = append(models, map[string]string{"id": name, "object": "model", "owned_by": "gateway"})
		}
		c.JSON(200, gin.H{"object": "list", "data": models})
	})
	r.POST("/chat/completions", func(c *gin.Context) {
		body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, MaxRequestBytes))
		if err != nil {
			status := 400
			code := "invalid_request"
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				status = 413
				code = "request_too_large"
			}
			chat.WriteError(c.Writer, status, code, err.Error())
			return
		}
		request, err := chat.Parse(body)
		if err != nil {
			chat.WriteError(c.Writer, 400, "invalid_request", err.Error())
			return
		}
		candidates := routes.Candidates(request.Model)
		if len(candidates) == 0 {
			proxy.WriteError(c.Writer, 404, "model_not_found")
			return
		}
		invocation := call.Call{Protocol: protocol.ProtocolChat, ID: RequestID(c.Request.Context()), Capability: request.Model, Stream: request.Stream, StartedAt: time.Now()}
		if accounting != nil {
			if err := accounting.Start(c.Request.Context(), invocation, identity.From(c), c.GetHeader("X-Client"), c.GetHeader("X-Trace-Id")); err != nil {
				log.Error("ledger start", "error", err)
				proxy.WriteError(c.Writer, 503, "ledger_unavailable")
				return
			}
		}
		outcome := forwarder.DispatchCandidates(c.Writer, c.Request, invocation, candidates, proxy.Request{Protocol: protocol.ProtocolChat, Raw: body, IR: request})
		if accounting != nil {
			if err := accounting.Finish(invocation, outcome); err != nil {
				log.Error("ledger finish", "request_id", invocation.ID, "error", err)
			}
		}
		terminal := outcome.RequestStatus()
		log.InfoContext(context.WithoutCancel(c.Request.Context()), "call", "request_id", invocation.ID, "capability", request.Model, "status", terminal)
	})
}
