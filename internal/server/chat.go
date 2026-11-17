package server

import (
	"context"
	"encoding/json"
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
	"github.com/tsukisic/gateway/internal/protocol/ir"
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
		request, code := parseChatRequest(c.Writer, c.Request.Body)
		if code != "" {
			status := http.StatusBadRequest
			if code == "request_too_large" {
				status = http.StatusRequestEntityTooLarge
			}
			proxy.WriteError(c.Writer, status, code)
			return
		}
		candidates := routes.Candidates(request.Model)
		if len(candidates) == 0 {
			proxy.WriteError(c.Writer, 404, "model_not_found")
			return
		}
		body, code := request.bodyFor(candidates[0].Model)
		if code != "" {
			proxy.WriteError(c.Writer, http.StatusBadRequest, code)
			return
		}
		var parsed ir.Request
		if candidates[0].Upstream.Protocol != protocol.ProtocolChat {
			var err error
			parsed, err = chat.Parse(body)
			if err != nil {
				proxy.WriteError(c.Writer, 400, "invalid_request")
				return
			}
		}
		invocation := call.Call{Protocol: protocol.ProtocolChat, ID: RequestID(c.Request.Context()), Capability: request.Model, Stream: request.Stream, StartedAt: time.Now()}
		if accounting != nil {
			if err := accounting.Start(c.Request.Context(), invocation, identity.From(c), c.GetHeader("X-Client"), c.GetHeader("X-Trace-Id")); err != nil {
				log.Error("ledger start", "error", err)
				proxy.WriteError(c.Writer, 503, "ledger_unavailable")
				return
			}
		}
		outcome := forwarder.Dispatch(c.Writer, c.Request, invocation, candidates[0], body, parsed, nil)
		if accounting != nil {
			if err := accounting.Finish(invocation, outcome); err != nil {
				log.Error("ledger finish", "request_id", invocation.ID, "error", err)
			}
		}
		terminal := call.RequestUpstreamFailed
		if len(outcome.Attempts) > 0 {
			terminal, _, _ = outcome.Attempts[len(outcome.Attempts)-1].Terminal()
		}
		log.InfoContext(context.WithoutCancel(c.Request.Context()), "call", "request_id", invocation.ID, "capability", request.Model, "status", terminal)
	})
}

// chatRequest keeps protocol fields intact while exposing the routing inputs.
type chatRequest struct {
	Model  string
	Stream bool
	fields map[string]json.RawMessage
}

func parseChatRequest(w http.ResponseWriter, reader io.ReadCloser) (chatRequest, string) {
	var request chatRequest
	body, err := io.ReadAll(http.MaxBytesReader(w, reader, MaxRequestBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return request, "request_too_large"
		}
		return request, "invalid_request"
	}
	if json.Unmarshal(body, &request.fields) != nil || request.fields == nil {
		return request, "invalid_request"
	}
	if json.Unmarshal(request.fields["model"], &request.Model) != nil || request.Model == "" {
		return request, "invalid_model"
	}
	if raw, ok := request.fields["stream"]; ok {
		if json.Unmarshal(raw, &request.Stream) != nil {
			return request, "invalid_stream"
		}
	}
	return request, ""
}

func (request chatRequest) bodyFor(model string) ([]byte, string) {
	request.fields["model"], _ = json.Marshal(model)
	if request.Stream {
		options := map[string]json.RawMessage{}
		if raw, ok := request.fields["stream_options"]; ok && string(raw) != "null" {
			if json.Unmarshal(raw, &options) != nil {
				return nil, "invalid_stream_options"
			}
		}
		if options == nil {
			options = make(map[string]json.RawMessage)
		}
		options["include_usage"] = json.RawMessage("true")
		request.fields["stream_options"], _ = json.Marshal(options)
	}
	body, err := json.Marshal(request.fields)
	if err != nil {
		return nil, "invalid_request"
	}
	return body, ""
}
