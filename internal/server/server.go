package server

import (
	"context"
	"crypto/rand"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/gateway/internal/requestid"
)

// New registers infrastructure routes. Business routes can be added to the engine.
func New(log *slog.Logger, ping func(context.Context) error) *gin.Engine {
	r := gin.New()
	r.Use(requestLogger(log), gin.Recovery())
	r.GET("/healthz", func(c *gin.Context) { c.Status(http.StatusOK) })
	r.GET("/readyz", func(c *gin.Context) {
		ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
		defer cancel()
		if err := ping(ctx); err != nil {
			c.Status(http.StatusServiceUnavailable)
			return
		}
		c.Status(http.StatusOK)
	})
	return r
}

func requestLogger(log *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		id := rand.Text()
		c.Request = c.Request.WithContext(requestid.WithContext(c.Request.Context(), id))
		c.Header("X-Request-Id", id)
		start := time.Now()
		c.Next()
		log.InfoContext(c.Request.Context(), "request",
			"request_id", id,
			"method", c.Request.Method,
			"path", c.Request.URL.Path,
			"status", c.Writer.Status(),
			"duration_ms", time.Since(start).Milliseconds(),
		)
	}
}
