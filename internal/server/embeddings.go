package server

import (
	"encoding/json"
	"errors"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/protocol/ir"
	"github.com/tsukisic/capgate/internal/proxy"
)

func (v *V1) registerEmbeddings(r *gin.RouterGroup) {
	r.POST("/embeddings", v.handleCall(parseEmbeddings))
}

func parseEmbeddings(body []byte) (proxy.Request, string, error) {
	var fields struct {
		Model  string
		Stream bool
	}
	if err := json.Unmarshal(body, &fields); err != nil {
		return proxy.Request{}, "invalid_request", err
	}
	if fields.Model == "" {
		return proxy.Request{}, "invalid_request", errors.New("model is required")
	}
	if fields.Stream {
		return proxy.Request{}, "invalid_request", errors.New("embeddings only supports non-streaming requests")
	}
	return proxy.Request{Protocol: protocol.ProtocolEmbedding, Raw: body, IR: ir.Request{Model: fields.Model}}, "", nil
}
