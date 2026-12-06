package server

import (
	"github.com/gin-gonic/gin"
	"github.com/tsukisic/capgate/internal/identity"
)

func mountTestV1(router *gin.Engine, entries *V1) {
	group := router.Group("/v1", Authenticate(identity.DefaultResolver{}))
	entries.Register(group)
}
