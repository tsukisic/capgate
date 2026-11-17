// Package admin exposes read-only management JSON endpoints.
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

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/ledger"
	"github.com/tsukisic/gateway/internal/protocol"
	"github.com/tsukisic/gateway/internal/server"
	"gorm.io/gorm"
)

type RequestList struct {
	Items      []ledger.Request `json:"items"`
	NextCursor string           `json:"next_cursor"`
}
type RequestDetail struct {
	Request  ledger.Request   `json:"request"`
	Attempts []ledger.Attempt `json:"attempts"`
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
func filter(c *gin.Context) (ledger.Filter, bool) {
	f := ledger.Filter{Limit: 50}
	parsers := map[string]func(string) bool{
		"consumer_id": func(value string) bool { return parseText(value, &f.ConsumerID) },
		"trace_id":    func(value string) bool { return parseText(value, &f.TraceID) },
		"client":      func(value string) bool { return parseText(value, &f.Client) },
		"limit":       func(value string) bool { return parseLimit(value, &f) },
		"since":       func(value string) bool { return parseSince(value, &f) },
		"cursor":      func(value string) bool { return parseCursor(value, &f) },
	}
	for field, values := range c.Request.URL.Query() {
		parse, known := parsers[field]
		if !known || len(values) != 1 || values[0] == "" || !parse(values[0]) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid query parameter", "field": field})
			return f, false
		}
	}
	return f, true
}

type handler struct {
	ledger       *ledger.Ledger
	log          *slog.Logger
	capabilities Capabilities
}

func Register(g *gin.RouterGroup, l *ledger.Ledger, cfg config.Config, log *slog.Logger) {
	h := handler{ledger: l, log: log, capabilities: capabilitiesFrom(cfg)}
	g.GET("/requests", h.listRequests)
	g.GET("/requests/:id", h.getRequest)
	g.GET("/capabilities", h.getCapabilities)
}
func (h *handler) queryFailed(c *gin.Context, err error) {
	h.log.Error("admin request query failed", "error", err, "request_id", server.RequestID(c.Request.Context()))
	c.JSON(http.StatusInternalServerError, gin.H{"error": "request query failed"})
}
func (h *handler) listRequests(c *gin.Context) {
	f, ok := filter(c)
	if !ok {
		return
	}
	rows, err := h.ledger.Requests(c.Request.Context(), f)
	if err != nil {
		h.queryFailed(c, err)
		return
	}
	result := RequestList{Items: rows}
	if len(rows) > f.Limit {
		result.Items = rows[:f.Limit]
		last := result.Items[len(result.Items)-1]
		raw, _ := json.Marshal(cursor{StartedAt: last.StartedAt, ID: last.ID})
		result.NextCursor = base64.RawURLEncoding.EncodeToString(raw)
	}
	c.JSON(http.StatusOK, result)
}
func (h *handler) getRequest(c *gin.Context) {
	row, attempts, err := h.ledger.Request(c.Request.Context(), c.Param("id"))
	if errors.Is(err, gorm.ErrRecordNotFound) {
		c.JSON(http.StatusNotFound, gin.H{"error": "request not found"})
		return
	}
	if err != nil {
		h.queryFailed(c, err)
		return
	}
	c.JSON(http.StatusOK, RequestDetail{Request: row, Attempts: attempts})
}
func (h *handler) getCapabilities(c *gin.Context) { c.JSON(http.StatusOK, h.capabilities) }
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
