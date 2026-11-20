package server

import (
	"github.com/gin-gonic/gin"
	"github.com/tsukisic/gateway/internal/protocol"
	"github.com/tsukisic/gateway/internal/protocol/chat"
	"github.com/tsukisic/gateway/internal/proxy"
)

func (v *V1) RegisterChat(r *gin.RouterGroup) {
	r.POST("/chat/completions", v.handleCall(func(body []byte) (proxy.Request, string, error) {
		request, err := chat.Parse(body)
		if err != nil {
			return proxy.Request{}, "invalid_request", err
		}
		return proxy.Request{Protocol: protocol.ProtocolChat, Raw: body, IR: request}, "", nil
	}))
}
