package server

import (
	"github.com/gin-gonic/gin"
	"github.com/tsukisic/gateway/internal/admin"
)

func RegisterAdmin(r *gin.RouterGroup, handler *admin.Handler) {
	r.GET("/requests", gin.WrapF(handler.ListRequests))
	r.GET("/requests/:id", func(c *gin.Context) {
		handler.GetRequest(c.Writer, c.Request, c.Param("id"))
	})
	r.GET("/capabilities", gin.WrapF(handler.GetCapabilities))
}
