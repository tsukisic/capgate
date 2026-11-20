package server

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/gateway/internal/identity"
)

func Authenticate(resolver identity.Resolver) gin.HandlerFunc {
	return func(c *gin.Context) {
		principal, ok := resolver.Resolve(c.Request)
		if !ok {
			c.AbortWithStatus(http.StatusUnauthorized)
			return
		}
		c.Request = c.Request.WithContext(identity.WithContext(c.Request.Context(), principal))
		c.Next()
	}
}
