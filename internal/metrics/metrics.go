// Package metrics exposes bounded-cardinality Prometheus instrumentation for the gateway.
package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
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
}

func New() *Metrics {
	reg := prometheus.NewRegistry()
	m := &Metrics{
		registry: reg,
		requestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_requests_total",
			Help: "Total HTTP requests served by the gateway.",
		}, []string{"method", "route", "status"}),
		requestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "gateway_request_duration_seconds",
			Help:    "HTTP request duration in seconds.",
			Buckets: prometheus.DefBuckets,
		}, []string{"method", "route"}),
		admissionTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_admission_total",
			Help: "Admission outcomes across consumer, delegated, and upstream checks.",
		}, []string{"result"}),
		entitlementCacheTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_entitlement_cache_total",
			Help: "Entitlement lookup results by cache tier.",
		}, []string{"tier", "result"}),
		entitlementWatermarkTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_entitlement_watermark_total",
			Help: "Entitlement monotonic watermark advancement and stale-writeback rejection outcomes.",
		}, []string{"result"}),
		apiKeyCacheTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_apikey_cache_total",
			Help: "API key cache lookup results.",
		}, []string{"result"}),
		leaseRenewTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_lease_renew_total",
			Help: "Redis lease renewal outcomes by lease scope.",
		}, []string{"scope", "result"}),
		walletColdLoadTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "gateway_wallet_cold_load_total",
			Help: "Redis wallet cold-load outcomes.",
		}, []string{"result"}),
	}
	reg.MustRegister(
		m.requestsTotal,
		m.requestDuration,
		m.admissionTotal,
		m.entitlementCacheTotal,
		m.entitlementWatermarkTotal,
		m.apiKeyCacheTotal,
		m.leaseRenewTotal,
		m.walletColdLoadTotal,
	)
	return m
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
