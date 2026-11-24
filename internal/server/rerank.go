package server

import (
	"encoding/json"
	"errors"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/gateway/internal/protocol"
	"github.com/tsukisic/gateway/internal/protocol/ir"
	"github.com/tsukisic/gateway/internal/proxy"
)

func (v *V1) registerRerank(r *gin.RouterGroup) {
	r.POST("/rerank", v.handleCall(parseRerank))
}

func parseRerank(body []byte) (proxy.Request, string, error) {
	var fields struct {
		Model     string
		Query     string
		Documents []string
		TopN      json.RawMessage `json:"top_n"`
		Stream    bool
	}
	if err := json.Unmarshal(body, &fields); err != nil {
		return proxy.Request{}, "invalid_request", err
	}
	if strings.TrimSpace(fields.Model) == "" || strings.TrimSpace(fields.Query) == "" {
		return proxy.Request{}, "invalid_request", errors.New("model and query are required")
	}
	if len(fields.Documents) == 0 {
		return proxy.Request{}, "invalid_request", errors.New("documents must contain at least one string")
	}
	for _, document := range fields.Documents {
		if strings.TrimSpace(document) == "" {
			return proxy.Request{}, "invalid_request", errors.New("documents must contain non-empty strings")
		}
	}
	if fields.Stream {
		return proxy.Request{}, "invalid_request", errors.New("rerank only supports non-streaming requests")
	}
	limit := len(fields.Documents)
	if len(fields.TopN) != 0 {
		var topN int
		if err := json.Unmarshal(fields.TopN, &topN); err != nil || topN < 1 {
			return proxy.Request{}, "invalid_request", errors.New("top_n must be a positive integer")
		}
		limit = min(limit, topN)
	}
	return proxy.Request{
		Protocol: protocol.ProtocolRerank, Raw: body, IR: ir.Request{Model: fields.Model},
		Rerank: proxy.RerankLimits{Documents: len(fields.Documents), MaxResults: limit},
	}, "", nil
}
