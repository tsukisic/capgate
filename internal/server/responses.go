package server

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/gateway/internal/call"
	"github.com/tsukisic/gateway/internal/identity"
	"github.com/tsukisic/gateway/internal/ledger"
	"github.com/tsukisic/gateway/internal/protocol/responses"
	"github.com/tsukisic/gateway/internal/proxy"
	"github.com/tsukisic/gateway/internal/route"

	"github.com/tsukisic/gateway/internal/protocol"
)

func RegisterResponses(r *gin.RouterGroup, log *slog.Logger, routes *route.Router, forwarder *proxy.Proxy, accounting *ledger.Ledger) {
	r.POST("/responses", func(c *gin.Context) {
		data, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, MaxRequestBytes))
		if err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				proxy.WriteError(c.Writer, 413, "request_too_large")
			} else {
				proxy.WriteError(c.Writer, 400, "invalid_request")
			}
			return
		}
		request, err := responses.Parse(data)
		if err != nil {
			code := "invalid_request"
			if errors.Is(err, responses.ErrUnsupportedFeature) {
				code = "unsupported_feature"
			}
			responses.WriteError(c.Writer, 400, code, err.Error())
			return
		}
		candidates := routes.Candidates(request.IR.Model)
		if len(candidates) == 0 {
			proxy.WriteError(c.Writer, 404, "model_not_found")
			return
		}
		invocation := call.Call{ID: RequestID(c.Request.Context()), Protocol: protocol.ProtocolResponses, Capability: request.IR.Model, Stream: request.IR.Stream, StartedAt: time.Now()}
		body, err := proxy.ResponsesBody(data, candidates[0].Model)
		if err != nil {
			responses.WriteError(c.Writer, 400, "invalid_request", err.Error())
			return
		}
		if accounting != nil {
			if err := accounting.Start(c.Request.Context(), invocation, identity.From(c), c.GetHeader("X-Client"), c.GetHeader("X-Trace-Id")); err != nil {
				log.Error("ledger start", "error", err)
				proxy.WriteError(c.Writer, 503, "ledger_unavailable")
				return
			}
		}
		outcome := forwarder.Dispatch(c.Writer, c.Request, invocation, candidates[0], body, request.IR, request.Custom)
		if accounting != nil {
			if err := accounting.Finish(invocation, outcome); err != nil {
				log.Error("ledger finish", "request_id", invocation.ID, "error", err)
			}
		}
	})
}
