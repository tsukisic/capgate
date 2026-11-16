// Package admin exposes read-only management JSON endpoints.
package admin

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/ledger"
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
	ID             string `json:"id"`
	BaseURL        string `json:"base_url"`
	Protocol       string `json:"protocol"`
	APIKeyEnv      string `json:"api_key_env"`
	MaxConcurrency int    `json:"max_concurrency"`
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

func invalid(c *gin.Context, field string) {
	c.JSON(400, gin.H{"error": "invalid query parameter", "field": field})
}
func filter(c *gin.Context) (ledger.Filter, bool) {
	f := ledger.Filter{Limit: 50}
	for field, values := range c.Request.URL.Query() {
		if len(values) != 1 || values[0] == "" {
			invalid(c, field)
			return f, false
		}
		value := values[0]
		switch field {
		case "consumer_id", "trace_id", "client":
			if len(value) > 1024 || strings.ContainsAny(value, "\r\n\x00") {
				invalid(c, field)
				return f, false
			}
			switch field {
			case "consumer_id":
				f.ConsumerID = value
			case "trace_id":
				f.TraceID = value
			case "client":
				f.Client = value
			}
		case "limit":
			n, e := strconv.Atoi(value)
			if e != nil || n < 1 || n > 100 {
				invalid(c, field)
				return f, false
			}
			f.Limit = n
		case "since":
			v, e := time.Parse(time.RFC3339Nano, value)
			if e != nil {
				invalid(c, field)
				return f, false
			}
			f.Since = &v
		case "cursor":
			raw, e := base64.RawURLEncoding.DecodeString(value)
			var v cursor
			if e != nil || len(raw) > 2048 || json.Unmarshal(raw, &v) != nil || v.ID == "" || v.StartedAt.IsZero() {
				invalid(c, field)
				return f, false
			}
			f.Before = &v.StartedAt
			f.BeforeID = v.ID
		default:
			invalid(c, field)
			return f, false
		}
	}
	return f, true
}
func Register(g *gin.RouterGroup, l *ledger.Ledger, cfg config.Config) {
	g.GET("/requests", func(c *gin.Context) {
		f, ok := filter(c)
		if !ok {
			return
		}
		rows, err := l.Requests(c.Request.Context(), f)
		if err != nil {
			c.JSON(500, gin.H{"error": "request query failed"})
			return
		}
		result := RequestList{Items: rows}
		if len(rows) > f.Limit {
			result.Items = rows[:f.Limit]
			last := result.Items[len(result.Items)-1]
			raw, _ := json.Marshal(cursor{last.StartedAt, last.ID})
			result.NextCursor = base64.RawURLEncoding.EncodeToString(raw)
		}
		c.JSON(200, result)
	})
	g.GET("/requests/:id", func(c *gin.Context) {
		row, attempts, err := l.Request(c.Request.Context(), c.Param("id"))
		if errors.Is(err, gorm.ErrRecordNotFound) {
			c.JSON(404, gin.H{"error": "request not found"})
			return
		}
		if err != nil {
			c.JSON(500, gin.H{"error": "request query failed"})
			return
		}
		c.JSON(http.StatusOK, RequestDetail{row, attempts})
	})
	result := Capabilities{Upstreams: []Upstream{}, Capabilities: []Capability{}}
	for _, u := range cfg.Upstreams {
		result.Upstreams = append(result.Upstreams, Upstream{u.ID, u.BaseURL, u.Protocol, u.APIKeyEnv, u.MaxConcurrency})
	}
	for _, v := range cfg.Capabilities {
		cap := Capability{Name: v.Name, Kind: v.Kind, Candidates: []Candidate{}}
		for _, v := range v.Candidates {
			cap.Candidates = append(cap.Candidates, Candidate{v.Upstream, v.Model})
		}
		result.Capabilities = append(result.Capabilities, cap)
	}
	g.GET("/capabilities", func(c *gin.Context) { c.JSON(200, result) })
}
