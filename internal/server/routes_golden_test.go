package server

import (
	"io"
	"log/slog"
	"slices"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/ledger"
	"github.com/tsukisic/gateway/internal/metrics"
)

func routeSnapshot(r *gin.Engine) []string {
	routes := r.Routes()
	out := make([]string, 0, len(routes))
	for _, rt := range routes {
		out = append(out, rt.Method+" "+rt.Path)
	}
	slices.Sort(out)
	return out
}

func TestRoutesGolden(t *testing.T) {
	gin.SetMode(gin.TestMode)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	baseInfra := []string{
		"GET /healthz",
		"GET /metrics",
		"GET /readyz",
	}

	baseAppRoutes := []string{
		// Admin read-only
		"GET /admin/capabilities",
		"GET /admin/reconcile",
		"GET /admin/requests",
		"GET /admin/requests/:id",
		"GET /admin/traces/:trace_id",
		"GET /admin/usage",
		// KB
		"DELETE /api/kb/documents/*path",
		"GET /api/kb/documents",
		"GET /api/kb/documents/*path",
		"GET /api/kb/jobs/:id",
		"PATCH /api/kb/documents/*path",
		"POST /api/kb/documents",
		// MCP (r.Any registers all 9 standard methods)
		"CONNECT /mcp",
		"DELETE /mcp",
		"GET /mcp",
		"HEAD /mcp",
		"OPTIONS /mcp",
		"PATCH /mcp",
		"POST /mcp",
		"PUT /mcp",
		"TRACE /mcp",
		// V1
		"GET /v1/models",
		"POST /v1/chat/completions",
		"POST /v1/embeddings",
		"POST /v1/rerank",
		"POST /v1/responses",
	}

	adminAccessRoutes := []string{
		"DELETE /admin/grants/:id",
		"DELETE /admin/keys/:id",
		"POST /admin/consumers",
		"POST /admin/consumers/:id/disable",
		"POST /admin/consumers/:id/grants",
		"POST /admin/consumers/:id/keys",
		"POST /admin/consumers/:id/topup",
		"POST /admin/dlq/:topic/messages/:id/replay",
		"POST /admin/plans",
		"POST /admin/projects",
		"PUT /admin/plans/:id",
	}

	combine := func(parts ...[]string) []string {
		var out []string
		for _, p := range parts {
			out = append(out, p...)
		}
		slices.Sort(out)
		return out
	}

	singleUserWant := combine(baseInfra, baseAppRoutes)
	apiKeyWant := combine(baseInfra, baseAppRoutes, adminAccessRoutes)
	noMetricsWant := combine([]string{"GET /healthz", "GET /readyz"}, baseAppRoutes)

	dummyRedis := redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})
	t.Cleanup(func() { _ = dummyRedis.Close() })

	cases := []struct {
		name        string
		cfg         config.Config
		opts        Options
		withMetrics bool
		want        []string
	}{
		{
			name: "single_user_no_redis",
			cfg: func() config.Config {
				var c config.Config
				c.Auth.Mode = config.AuthSingleUser
				return c
			}(),
			withMetrics: true,
			want:        singleUserWant,
		},
		{
			name: "single_user_with_redis",
			cfg: func() config.Config {
				var c config.Config
				c.Auth.Mode = config.AuthSingleUser
				return c
			}(),
			opts:        Options{Redis: dummyRedis, Metrics: metrics.New()},
			withMetrics: true,
			want:        singleUserWant,
		},
		{
			name: "single_user_without_metrics",
			cfg: func() config.Config {
				var c config.Config
				c.Auth.Mode = config.AuthSingleUser
				return c
			}(),
			withMetrics: false,
			want:        noMetricsWant,
		},
		{
			name: "api_key_no_redis_sync",
			cfg: func() config.Config {
				var c config.Config
				c.Auth.Mode = config.AuthAPIKey
				c.Settlement.Mode = config.SettlementSync
				return c
			}(),
			withMetrics: true,
			want:        apiKeyWant,
		},
		{
			name: "api_key_with_redis_sync",
			cfg: func() config.Config {
				var c config.Config
				c.Auth.Mode = config.AuthAPIKey
				c.Settlement.Mode = config.SettlementSync
				return c
			}(),
			opts:        Options{Redis: dummyRedis, Metrics: metrics.New()},
			withMetrics: true,
			want:        apiKeyWant,
		},
		{
			name: "api_key_with_redis_async",
			cfg: func() config.Config {
				var c config.Config
				c.Auth.Mode = config.AuthAPIKey
				c.Settlement.Mode = config.SettlementAsync
				return c
			}(),
			opts:        Options{Redis: dummyRedis, Metrics: metrics.New()},
			withMetrics: true,
			want:        apiKeyWant,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var m *metrics.Metrics
			if tc.withMetrics {
				m = metrics.New()
			}
			r := NewWithMetrics(log, nil, m)
			accounting := ledger.New(nil)
			RegisterRoutesWithOptions(r, tc.cfg, nil, nil, accounting, log, tc.opts)

			got := routeSnapshot(r)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("routes mismatch:\n got (%d): %v\nwant (%d): %v", len(got), got, len(tc.want), tc.want)
			}
		})
	}
}
