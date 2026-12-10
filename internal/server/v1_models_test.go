package server

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/entitlement"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/route"
)

func TestV1ModelsRichMetadataAndFiltering(t *testing.T) {
	cfg := config.Config{
		Upstreams: []config.Upstream{
			{ID: "u-chat", BaseURL: "https://chat.example/v1", Protocol: protocol.ProtocolChat, MaxConcurrency: 1},
			{ID: "u-resp", BaseURL: "https://resp.example/v1", Protocol: protocol.ProtocolResponses, MaxConcurrency: 1},
			{ID: "u-emb", BaseURL: "https://emb.example/v1", Protocol: protocol.ProtocolEmbedding, MaxConcurrency: 1},
			{ID: "u-rerank", BaseURL: "https://rerank.example/v1", Protocol: protocol.ProtocolRerank, MaxConcurrency: 1},
		},
		Capabilities: []config.Capability{
			{
				Name: "chat-primary",
				Kind: config.CapabilityChat,
				Metadata: &config.CapabilityMetadata{
					DisplayName:     "Chat Primary",
					ContextWindow:   131072,
					MaxOutputTokens: 16384,
					ReasoningLevels: []string{"low", "medium", "high"},
				},
				Candidates: []config.Candidate{
					{Upstream: "u-chat", Model: "m-chat"},
					{Upstream: "u-resp", Model: "m-resp"},
				},
			},
			{
				Name:       "responses-primary",
				Kind:       config.CapabilityChat,
				Candidates: []config.Candidate{{Upstream: "u-resp", Model: "m-resp"}},
			},
			{
				Name: "embed-primary",
				Kind: config.CapabilityEmbedding,
				Metadata: &config.CapabilityMetadata{
					DisplayName:   "BGE-M3",
					ContextWindow: 8192,
				},
				Candidates: []config.Candidate{{Upstream: "u-emb", Model: "baai/bge-m3"}},
			},
			{
				Name:       "rerank-primary",
				Kind:       config.CapabilityRerank,
				Candidates: []config.Candidate{{Upstream: "u-rerank", Model: "cohere/rerank"}},
			},
		},
	}

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	v1 := NewV1(log, route.New(cfg), nil, nil)

	t.Run("all capabilities with kind, native_endpoints and omitempty metadata", func(t *testing.T) {
		r := New(log, func(context.Context) error { return nil })
		mountTestV1(r, v1)

		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/models", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}

		var body struct {
			Object string           `json:"object"`
			Data   []map[string]any `json:"data"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if body.Object != "list" || len(body.Data) != 4 {
			t.Fatalf("unexpected response: %+v", body)
		}

		var typed struct {
			Data []v1Model `json:"data"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &typed); err != nil {
			t.Fatalf("unmarshal typed: %v", err)
		}

		m0 := typed.Data[0]
		if m0.ID != "chat-primary" || m0.Object != "model" || m0.OwnedBy != "capgate" || m0.Kind != "chat" ||
			!slices.Equal(m0.NativeEndpoints, []string{"/v1/chat/completions", "/v1/responses"}) ||
			m0.DisplayName != "Chat Primary" || m0.ContextWindow != 131072 || m0.MaxOutputTokens != 16384 ||
			!slices.Equal(m0.ReasoningLevels, []string{"low", "medium", "high"}) {
			t.Fatalf("chat-primary mismatch: %+v", m0)
		}

		m1 := typed.Data[1]
		if m1.ID != "responses-primary" || m1.Kind != "chat" ||
			!slices.Equal(m1.NativeEndpoints, []string{"/v1/responses", "/v1/chat/completions"}) {
			t.Fatalf("responses-primary mismatch: %+v", m1)
		}
		for _, omitted := range []string{"display_name", "context_window", "max_output_tokens", "reasoning_levels"} {
			if _, exists := body.Data[1][omitted]; exists {
				t.Fatalf("expected %q omitted when metadata nil, got %+v", omitted, body.Data[1])
			}
		}

		m2 := typed.Data[2]
		if m2.ID != "embed-primary" || m2.Kind != "embedding" ||
			!slices.Equal(m2.NativeEndpoints, []string{"/v1/embeddings"}) ||
			m2.DisplayName != "BGE-M3" || m2.ContextWindow != 8192 {
			t.Fatalf("embed-primary mismatch: %+v", m2)
		}

		m3 := typed.Data[3]
		if m3.ID != "rerank-primary" || m3.Kind != "rerank" ||
			!slices.Equal(m3.NativeEndpoints, []string{"/v1/rerank"}) {
			t.Fatalf("rerank-primary mismatch: %+v", m3)
		}
	})

	t.Run("preserves entitlement AllowsCapability filtering", func(t *testing.T) {
		r := New(log, func(context.Context) error { return nil })
		group := r.Group("/v1", Authenticate(testStaticResolver{}), func(c *gin.Context) {
			snap := &entitlement.Snapshot{
				Plan: entitlement.Plan{
					Capabilities: map[string]json.RawMessage{
						"responses-primary": json.RawMessage(`{}`),
						"rerank-primary":    json.RawMessage(`{}`),
					},
				},
			}
			c.Request = c.Request.WithContext(entitlement.WithContext(c.Request.Context(), snap))
			c.Next()
		})
		v1.Register(group)

		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/models", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
		var typed struct {
			Data []v1Model `json:"data"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &typed); err != nil {
			t.Fatal(err)
		}
		got := make([]string, 0, len(typed.Data))
		for _, m := range typed.Data {
			got = append(got, m.ID)
		}
		if !slices.Equal(got, []string{"responses-primary", "rerank-primary"}) {
			t.Fatalf("filtered models = %v, want [responses-primary rerank-primary]", got)
		}
	})
}
