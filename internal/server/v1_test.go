package server

import (
	"github.com/gin-gonic/gin"
	"github.com/tsukisic/gateway/internal/identity"
)

func mountTestV1(router *gin.Engine, entries *V1) {
	group := router.Group("/v1", Authenticate(identity.DefaultResolver{}))
	entries.RegisterModels(group)
	entries.RegisterChat(group)
	entries.RegisterResponses(group)
}
