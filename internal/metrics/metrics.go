// Package metrics exposes bounded-cardinality Prometheus instrumentation for the gateway.
package metrics

import (
	"database/sql"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics owns an isolated Prometheus registry so multiple gateway instances
// in the same process (such as multi-instance tests) never collide.
type Metrics struct {
	registry *prometheus.Registry

	requestsTotal             *prometheus.CounterVec
	requestDuration           *prometheus.HistogramVec
	admissionTotal            *prometheus.CounterVec
	entitlementCacheTotal     *prometheus.CounterVec
	entitlementWatermarkTotal *prometheus.CounterVec
	apiKeyCacheTotal          *prometheus.CounterVec
	leaseRenewTotal           *prometheus.CounterVec
	walletColdLoadTotal       *prometheus.CounterVec
	upstreamAttemptsTotal     *prometheus.CounterVec
	upstreamCooldownTotal     *prometheus.CounterVec
	firstOutputDuration       *prometheus.HistogramVec
	kbSearchTotal             *prometheus.CounterVec
	mcpToolCallsTotal         *prometheus.CounterVec
	mcpToolDuration           *prometheus.HistogramVec
	settlePoisonMessagesTotal *prometheus.CounterVec
}

func New() *Metrics {
	reg := prometheus.NewRegistry()
	m := &Metrics{
		registry: reg,
		requestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "capgate_requests_total",
			Help: "Total HTTP requests served by the gateway.",
		}, []string{"method", "route", "status"}),
		requestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "capgate_request_duration_seconds",
			Help:    "HTTP request duration in seconds.",
			Buckets: prometheus.DefBuckets,
		}, []string{"method", "route"}),
		admissionTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "capgate_admission_total",
			Help: "Admission outcomes across consumer, delegated, and upstream checks.",
		}, []string{"result"}),
		entitlementCacheTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "capgate_entitlement_cache_total",
			Help: "Entitlement lookup results by cache tier.",
		}, []string{"tier", "result"}),
		entitlementWatermarkTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "capgate_entitlement_watermark_total",
			Help: "Entitlement monotonic watermark advancement and stale-writeback rejection outcomes.",
		}, []string{"result"}),
		apiKeyCacheTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "capgate_apikey_cache_total",
			Help: "API key cache lookup results.",
		}, []string{"result"}),
		leaseRenewTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "capgate_lease_renew_total",
			Help: "Redis lease renewal outcomes by lease scope.",
		}, []string{"scope", "result"}),
		walletColdLoadTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "capgate_wallet_cold_load_total",
			Help: "Redis wallet cold-load outcomes.",
		}, []string{"result"}),
		upstreamAttemptsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "capgate_upstream_attempts_total",
			Help: "Upstream candidate attempts by upstream ID and terminal outcome.",
		}, []string{"upstream", "outcome"}),
		upstreamCooldownTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "capgate_upstream_cooldown_total",
			Help: "Upstream cooldown activations by upstream ID and bounded reason.",
		}, []string{"upstream", "reason"}),
		firstOutputDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "capgate_first_output_seconds",
			Help:    "Time from request start to first effective output by capability.",
			Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
		}, []string{"capability"}),
		kbSearchTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "capgate_kb_search_total",
			Help: "Knowledge search calls by rerank status and degrade reason.",
		}, []string{"reranked", "degrade_reason"}),
		mcpToolCallsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "capgate_mcp_tool_calls_total",
			Help: "Authorized remote MCP tool calls by configured upstream and terminal status.",
		}, []string{"upstream", "status"}),
		mcpToolDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "capgate_mcp_tool_duration_seconds",
			Help:    "Duration of authorized remote MCP tool calls by configured upstream in seconds.",
			Buckets: prometheus.DefBuckets,
		}, []string{"upstream"}),
		settlePoisonMessagesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "capgate_settle_poison_messages_total",
			Help: "Unrecoverable malformed or invalid usage messages skipped by the settler.",
		}, []string{"reason"}),
	}
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.requestsTotal,
		m.requestDuration,
		m.admissionTotal,
		m.entitlementCacheTotal,
		m.entitlementWatermarkTotal,
		m.apiKeyCacheTotal,
		m.leaseRenewTotal,
		m.walletColdLoadTotal,
		m.upstreamAttemptsTotal,
		m.upstreamCooldownTotal,
		m.firstOutputDuration,
		m.kbSearchTotal,
		m.mcpToolCallsTotal,
		m.mcpToolDuration,
		m.settlePoisonMessagesTotal,
	)
	return m
}

// RegisterDBStats registers Go's sql.DBStats collector on this registry.
func (m *Metrics) RegisterDBStats(sqlDB *sql.DB, dbName string) {
	if m == nil || sqlDB == nil {
		return
	}
	m.registry.MustRegister(collectors.NewDBStatsCollector(sqlDB, dbName))
}

// Handler serves the Prometheus exposition format for this registry.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

func (m *Metrics) ObserveRequest(method, route string, status int, d time.Duration) {
	if m == nil {
		return
	}
	if route == "" {
		route = "unmatched"
	}
	m.requestsTotal.WithLabelValues(method, route, strconv.Itoa(status)).Inc()
	m.requestDuration.WithLabelValues(method, route).Observe(d.Seconds())
}

func (m *Metrics) IncAdmission(result string) {
	if m == nil {
		return
	}
	m.admissionTotal.WithLabelValues(result).Inc()
}

func (m *Metrics) IncEntitlementCache(tier, result string) {
	if m == nil {
		return
	}
	m.entitlementCacheTotal.WithLabelValues(tier, result).Inc()
}

func (m *Metrics) IncEntitlementWatermark(result string) {
	if m == nil {
		return
	}
	m.entitlementWatermarkTotal.WithLabelValues(result).Inc()
}

func (m *Metrics) IncAPIKeyCache(result string) {
	if m == nil {
		return
	}
	m.apiKeyCacheTotal.WithLabelValues(result).Inc()
}

func (m *Metrics) IncLeaseRenew(scope, result string) {
	if m == nil {
		return
	}
	m.leaseRenewTotal.WithLabelValues(scope, result).Inc()
}

func (m *Metrics) IncWalletColdLoad(result string) {
	if m == nil {
		return
	}
	m.walletColdLoadTotal.WithLabelValues(result).Inc()
}

func (m *Metrics) IncUpstreamAttempt(upstream, outcome string) {
	if m == nil {
		return
	}
	m.upstreamAttemptsTotal.WithLabelValues(upstream, outcome).Inc()
}

func (m *Metrics) IncUpstreamCooldown(upstream, reason string) {
	if m == nil {
		return
	}
	switch reason {
	case "rate_limit", "auth_error", "server_error", "timeout", "first_output_timeout", "transport":
	default:
		reason = "other"
	}
	m.upstreamCooldownTotal.WithLabelValues(upstream, reason).Inc()
}

func (m *Metrics) ObserveFirstOutput(capability string, d time.Duration) {
	if m == nil || d < 0 {
		return
	}
	m.firstOutputDuration.WithLabelValues(capability).Observe(d.Seconds())
}

func (m *Metrics) IncKBSearch(reranked bool, degradeReason string) {
	if m == nil {
		return
	}
	m.kbSearchTotal.WithLabelValues(strconv.FormatBool(reranked), normalizeDegradeReason(degradeReason)).Inc()
}

func (m *Metrics) ObserveMCPToolCall(upstream, status string, d time.Duration) {
	if m == nil {
		return
	}
	m.mcpToolCallsTotal.WithLabelValues(upstream, normalizeMCPToolStatus(status)).Inc()
	if d >= 0 {
		m.mcpToolDuration.WithLabelValues(upstream).Observe(d.Seconds())
	}
}

func normalizeMCPToolStatus(status string) string {
	switch status {
	case "ok", "upstream_failed", "client_canceled", "rejected", "abandoned":
		return status
	default:
		return "other"
	}
}

func (m *Metrics) IncSettlePoisonMessage(reason string) {
	if m == nil {
		return
	}
	switch reason {
	case "invalid_json", "missing_required_field", "invalid_cost":
	default:
		reason = "other"
	}
	m.settlePoisonMessagesTotal.WithLabelValues(reason).Inc()
}

func normalizeDegradeReason(reason string) string {
	switch reason {
	case "":
		return "none"
	case "disabled", "unconfigured", "timeout", "busy", "unauthorized", "forbidden", "upstream_error", "invalid_response":
		return reason
	default:
		return "other"
	}
}
