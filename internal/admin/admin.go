// Package admin exposes management JSON endpoints.
package admin

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/ledger"
	"github.com/tsukisic/gateway/internal/observe"
	"github.com/tsukisic/gateway/internal/protocol"
	"github.com/tsukisic/gateway/internal/reconcile"
	"github.com/tsukisic/gateway/internal/requestid"
	"github.com/tsukisic/gateway/internal/rollup"
	"gorm.io/gorm"
)

type UsageDailyList struct {
	Items []rollup.DailyUsage `json:"items"`
}

type RequestList struct {
	Items      []ledger.Request `json:"items"`
	NextCursor string           `json:"next_cursor"`
}
type RequestDetail struct {
	Request  ledger.Request   `json:"request"`
	Attempts []ledger.Attempt `json:"attempts"`
	Children []ledger.Request `json:"children"`
}
type Upstream struct {
	ID             string            `json:"id"`
	BaseURL        string            `json:"base_url"`
	Protocol       protocol.Protocol `json:"protocol"`
	APIKeyEnv      string            `json:"api_key_env"`
	MaxConcurrency int               `json:"max_concurrency"`
}
type Candidate struct {
	Upstream string `json:"upstream"`
	Model    string `json:"model"`
}
type Capability struct {
	Name       string      `json:"name"`
	Kind       string      `json:"kind"`
	Candidates []Candidate `json:"candidates"`
}
type Capabilities struct {
	Upstreams    []Upstream   `json:"upstreams"`
	Capabilities []Capability `json:"capabilities"`
}
type cursor struct {
	StartedAt time.Time `json:"started_at"`
	ID        string    `json:"id"`
}

func parseText(value string, target *string) bool {
	if len(value) > 1024 || strings.ContainsAny(value, "\r\n\x00") {
		return false
	}
	*target = value
	return true
}
func parseLimit(value string, f *ledger.Filter) bool {
	limit, err := strconv.Atoi(value)
	if err != nil || limit < 1 || limit > 100 {
		return false
	}
	f.Limit = limit
	return true
}
func parseSince(value string, f *ledger.Filter) bool {
	since, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return false
	}
	f.Since = &since
	return true
}
func parseCursor(value string, f *ledger.Filter) bool {
	raw, err := base64.RawURLEncoding.DecodeString(value)
	var position cursor
	if err != nil || len(raw) > 2048 || json.Unmarshal(raw, &position) != nil || position.ID == "" || position.StartedAt.IsZero() {
		return false
	}
	f.Before = &position.StartedAt
	f.BeforeID = position.ID
	return true
}
func filter(w http.ResponseWriter, r *http.Request) (ledger.Filter, bool) {
	f := ledger.Filter{Limit: 50}
	parsers := map[string]func(string) bool{
		"consumer_id": func(value string) bool { return parseText(value, &f.ConsumerID) },
		"trace_id":    func(value string) bool { return parseText(value, &f.TraceID) },
		"client":      func(value string) bool { return parseText(value, &f.Client) },
		"limit":       func(value string) bool { return parseLimit(value, &f) },
		"since":       func(value string) bool { return parseSince(value, &f) },
		"cursor":      func(value string) bool { return parseCursor(value, &f) },
	}
	for field, values := range r.URL.Query() {
		parse, known := parsers[field]
		if !known || len(values) != 1 || values[0] == "" || !parse(values[0]) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid query parameter", "field": field})
			return f, false
		}
	}
	return f, true
}

type Handler struct {
	ledger       *ledger.Ledger
	log          *slog.Logger
	capabilities Capabilities
	reconciler   *reconcile.Reconciler
	db           *gorm.DB
}

func New(l *ledger.Ledger, cfg config.Config, log *slog.Logger) *Handler {
	var rec *reconcile.Reconciler
	var db *gorm.DB
	if l != nil && l.DB() != nil {
		db = l.DB()
		rec = reconcile.New(db, nil, nil, reconcile.Config{}, log)
	}
	return &Handler{ledger: l, log: log, capabilities: capabilitiesFrom(cfg), reconciler: rec, db: db}
}

// WithDB attaches the database used by GET /admin/traces/{trace_id}.
func (h *Handler) WithDB(db *gorm.DB) *Handler {
	if db != nil {
		h.db = db
	}
	return h
}

// WithReconciler attaches a Reconciler (with optional Redis/Admission clients) for GET /admin/reconcile.
func (h *Handler) WithReconciler(r *reconcile.Reconciler) *Handler {
	if r != nil {
		h.reconciler = r
	}
	return h
}
func (h *Handler) queryFailed(w http.ResponseWriter, r *http.Request, err error) {
	h.log.Error("admin request query failed", "error", err, "request_id", requestid.FromContext(r.Context()))
	writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "request query failed"})
}
func (h *Handler) ListRequests(w http.ResponseWriter, r *http.Request) {
	f, ok := filter(w, r)
	if !ok {
		return
	}
	rows, err := h.ledger.Requests(r.Context(), f)
	if err != nil {
		h.queryFailed(w, r, err)
		return
	}
	result := RequestList{Items: rows}
	if len(rows) > f.Limit {
		result.Items = rows[:f.Limit]
		last := result.Items[len(result.Items)-1]
		raw, _ := json.Marshal(cursor{StartedAt: last.StartedAt, ID: last.ID})
		result.NextCursor = base64.RawURLEncoding.EncodeToString(raw)
	}
	writeJSON(w, http.StatusOK, result)
}
func (h *Handler) GetRequest(w http.ResponseWriter, r *http.Request, id string) {
	row, attempts, children, err := h.ledger.Request(r.Context(), id)
	if errors.Is(err, ledger.ErrNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "request not found"})
		return
	}
	if err != nil {
		h.queryFailed(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, RequestDetail{Request: row, Attempts: attempts, Children: children})
}
func (h *Handler) GetCapabilities(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.capabilities)
}

// GetTrace aggregates one trace across /v1 calls and MCP tool calls. The trace
// stays inside one project; project_id is required only when a trace id is not
// unique across projects.
func (h *Handler) GetTrace(w http.ResponseWriter, r *http.Request, traceID string) {
	var projectID string
	for field, values := range r.URL.Query() {
		if field != "project_id" || len(values) != 1 || values[0] == "" || !parseText(values[0], &projectID) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid query parameter", "field": field})
			return
		}
	}
	var validatedTrace string
	if traceID == "" || !parseText(traceID, &validatedTrace) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid trace id"})
		return
	}
	if h.db == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "trace aggregation is unavailable"})
		return
	}
	detail, err := observe.BuildTrace(r.Context(), h.db, validatedTrace, projectID)
	switch {
	case errors.Is(err, observe.ErrNotFound):
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "trace not found"})
		return
	case errors.Is(err, observe.ErrAmbiguousProject):
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error(), "field": "project_id"})
		return
	case err != nil:
		h.queryFailed(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

func (h *Handler) GetUsage(w http.ResponseWriter, r *http.Request) {
	var consumerID, day string
	for field, values := range r.URL.Query() {
		if len(values) != 1 || values[0] == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid query parameter", "field": field})
			return
		}
		switch field {
		case "consumer_id":
			if !parseText(values[0], &consumerID) {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid query parameter", "field": field})
				return
			}
		case "day":
			if len(values[0]) != 10 {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid query parameter", "field": field})
				return
			}
			if _, err := time.Parse("2006-01-02", values[0]); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid query parameter", "field": field})
				return
			}
			day = values[0]
		default:
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid query parameter", "field": field})
			return
		}
	}
	items, err := rollup.QueryDaily(r.Context(), h.ledger.DB(), consumerID, day)
	if err != nil {
		h.queryFailed(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, UsageDailyList{Items: items})
}

func (h *Handler) GetReconcile(w http.ResponseWriter, r *http.Request) {
	repair := false
	for field, values := range r.URL.Query() {
		if field != "repair" || len(values) != 1 || values[0] == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid query parameter", "field": field})
			return
		}
		switch values[0] {
		case "true":
			repair = true
		case "false":
			repair = false
		default:
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid query parameter", "field": field})
			return
		}
	}
	if h.reconciler == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "reconciler not configured"})
		return
	}
	var (
		report reconcile.Report
		err    error
	)
	if repair {
		report, err = h.reconciler.RunOnce(r.Context())
	} else {
		report, err = h.reconciler.Check(r.Context())
	}
	if err != nil {
		h.log.Error("admin reconcile failed", "repair", repair, "error", err, "request_id", requestid.FromContext(r.Context()))
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "reconcile failed"})
		return
	}
	writeJSON(w, http.StatusOK, report)
}
func capabilitiesFrom(cfg config.Config) Capabilities {
	result := Capabilities{Upstreams: []Upstream{}, Capabilities: []Capability{}}
	for _, upstream := range cfg.Upstreams {
		result.Upstreams = append(result.Upstreams, Upstream{ID: upstream.ID, BaseURL: upstream.BaseURL, Protocol: upstream.Protocol, APIKeyEnv: upstream.APIKeyEnv, MaxConcurrency: upstream.MaxConcurrency})
	}
	for _, configured := range cfg.Capabilities {
		capability := Capability{Name: configured.Name, Kind: string(configured.Kind), Candidates: []Candidate{}}
		for _, candidate := range configured.Candidates {
			capability.Candidates = append(capability.Candidates, Candidate{Upstream: candidate.Upstream, Model: candidate.Model})
		}
		result.Capabilities = append(result.Capabilities, capability)
	}
	return result
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	data, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	_, _ = w.Write(data)
}
