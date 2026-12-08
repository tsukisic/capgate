package server

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/capgate/internal/admin"
)

func RegisterAdmin(r *gin.RouterGroup, handler *admin.Handler) {
	r.GET("/requests", gin.WrapF(handler.ListRequests))
	r.GET("/requests/:id", func(c *gin.Context) {
		handler.GetRequest(c.Writer, c.Request, c.Param("id"))
	})
	r.GET("/capabilities", gin.WrapF(handler.GetCapabilities))
	r.GET("/traces/:trace_id", func(c *gin.Context) {
		handler.GetTrace(c.Writer, c.Request, c.Param("trace_id"))
	})
	r.GET("/usage", gin.WrapF(handler.GetUsage))
	r.GET("/reconcile", gin.WrapF(handler.GetReconcile))
}

func RegisterAdminAccess(r *gin.RouterGroup, handler *admin.AccessHandler) {
	r.POST("/projects", gin.WrapF(handler.CreateProject))
	r.POST("/plans", gin.WrapF(handler.CreatePlan))
	r.PUT("/plans/:id", accessResource(handler.UpdatePlan))
	r.POST("/consumers", gin.WrapF(handler.CreateConsumer))
	r.POST("/consumers/:id/disable", accessResource(handler.DisableConsumer))
	r.POST("/consumers/:id/topup", accessResource(handler.TopUpConsumer))
	r.POST("/consumers/:id/keys", accessResource(handler.IssueKey))
	r.DELETE("/keys/:id", accessResource(handler.RevokeKey))
	r.POST("/consumers/:id/grants", accessResource(handler.AddGrant))
	r.DELETE("/grants/:id", accessResource(handler.DeleteGrant))
	r.POST("/dlq/:topic/messages/:id/replay", func(c *gin.Context) {
		handler.ReplayDLQMessage(c.Writer, c.Request, c.Param("topic"), c.Param("id"))
	})
}

func accessResource(handle func(http.ResponseWriter, *http.Request, string)) gin.HandlerFunc {
	return func(c *gin.Context) {
		handle(c.Writer, c.Request, c.Param("id"))
	}
}
