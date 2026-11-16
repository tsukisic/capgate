package server

import (
	"encoding/json"
	"errors"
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
		invocation := call.Call{ID: RequestID(c.Request.Context()), Capability: request.Model, Stream: request.Stream, StartedAt: time.Now()}
		outcome := forwarder.Forward(c.Writer, c.Request, invocation, candidates[0], body)
		log.InfoContext(c.Request.Context(), "call", "request_id", invocation.ID, "capability", request.Model, "status", outcome.Status, "outcome", outcome)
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
	body, err := json.Marshal(request.fields)
	if err != nil {
		return nil, "invalid_request"
	}
	return body, ""
}
