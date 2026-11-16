package server

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/gateway/internal/call"
	"github.com/tsukisic/gateway/internal/proxy"
	"github.com/tsukisic/gateway/internal/route"
)

const MaxRequestBytes = 32 * 1024 * 1024

func RegisterChat(r *gin.Engine, log *slog.Logger, routes *route.Router, forwarder *proxy.Proxy) {
	r.GET("/v1/models", func(c *gin.Context) {
		models := make([]map[string]string, 0)
		for _, name := range routes.Names() {
			models = append(models, map[string]string{"id": name, "object": "model", "owned_by": "gateway"})
		}
		c.JSON(200, gin.H{"object": "list", "data": models})
	})
	r.POST("/v1/chat/completions", func(c *gin.Context) {
		body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, MaxRequestBytes))
		if err != nil {
			proxy.WriteError(c.Writer, 413, "request_too_large")
			return
		}
		var fields map[string]json.RawMessage
		if json.Unmarshal(body, &fields) != nil || fields == nil {
			proxy.WriteError(c.Writer, 400, "invalid_request")
			return
		}
		var model string
		var stream bool
		if json.Unmarshal(fields["model"], &model) != nil || model == "" {
			proxy.WriteError(c.Writer, 400, "invalid_model")
			return
		}
		if raw, ok := fields["stream"]; ok {
			if json.Unmarshal(raw, &stream) != nil {
				proxy.WriteError(c.Writer, 400, "invalid_stream")
				return
			}
		}
		candidates := routes.Candidates(model)
		if len(candidates) == 0 {
			proxy.WriteError(c.Writer, 404, "model_not_found")
			return
		}
		fields["model"], _ = json.Marshal(candidates[0].Model)
		body, err = json.Marshal(fields)
		if err != nil {
			proxy.WriteError(c.Writer, 400, "invalid_request")
			return
		}
		invocation := call.Call{ID: RequestID(c.Request.Context()), Capability: model, Stream: stream, StartedAt: time.Now()}
		outcome := forwarder.Forward(c.Writer, c.Request, invocation, candidates[0], body)
		log.InfoContext(c.Request.Context(), "call", "request_id", invocation.ID, "capability", model, "status", outcome.Status, "outcome", outcome)
	})
}
