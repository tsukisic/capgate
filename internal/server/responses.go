package server

import (
	"errors"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/gateway/internal/protocol"
	"github.com/tsukisic/gateway/internal/protocol/responses"
	"github.com/tsukisic/gateway/internal/proxy"
)

func (v *V1) RegisterResponses(r *gin.RouterGroup) {
	r.POST("/responses", v.handleCall(func(body []byte) (proxy.Request, string, error) {
		request, err := responses.Parse(body)
		if errors.Is(err, responses.ErrUnsupportedFeature) {
			return proxy.Request{}, "unsupported_feature", err
		}
		if err != nil {
			return proxy.Request{}, "invalid_request", err
		}
		return proxy.Request{Protocol: protocol.ProtocolResponses, Raw: body, IR: request.IR, Custom: request.Custom}, "", nil
	}))
}
