package server

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/gateway/internal/admin"
	"github.com/tsukisic/gateway/internal/call"
	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/identity"
	"github.com/tsukisic/gateway/internal/ledger"
	"github.com/tsukisic/gateway/internal/pg/pgtest"
	"github.com/tsukisic/gateway/internal/pricing"
	"github.com/tsukisic/gateway/internal/protocol"
	"github.com/tsukisic/gateway/internal/proxy"
	"github.com/tsukisic/gateway/internal/route"
	"github.com/tsukisic/gateway/internal/upstreamslots"
)

func TestEmbeddings(t *testing.T) {
	const embeddingBody = `{"model":"embed-default","input":["hello","world"],"encoding_format":"float"}`
	const embeddingResponse = `{"object":"list","data":[{"embedding":[0.25]},{"embedding":[0.5]}],"usage":{"prompt_tokens":5,"total_tokens":5}}`
	t.Setenv("EMBEDDING_TEST_KEY", "upstream-key")
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if r.Method != "POST" || r.URL.Path != "/v1/embeddings" || r.Header.Get("Authorization") != "Bearer upstream-key" || r.Header.Get("X-Parent-Request-Id") != "" {
			t.Errorf("unexpected upstream request: %s %s", r.Method, r.URL.Path)
		}
		if string(body["input"]) != `["hello","world"]` || string(body["encoding_format"]) != `"float"` {
			t.Errorf("embedding fields changed: %s", body)
		}
		switch string(body["model"]) {
		case `"unavailable"`:
			w.WriteHeader(http.StatusBadGateway)
			return
		case `"BAAI/bge-m3"`:
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, embeddingResponse)
		default:
			t.Errorf("unexpected upstream model: %s", body["model"])
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer upstream.Close()

	cfg := config.Config{
		Upstreams: []config.Upstream{{ID: "bge", BaseURL: upstream.URL + "/v1", Protocol: protocol.ProtocolEmbedding, APIKeyEnv: "EMBEDDING_TEST_KEY", MaxConcurrency: 1}},
		Capabilities: []config.Capability{
			{Name: "embed-default", Kind: config.CapabilityEmbedding, Candidates: []config.Candidate{{Upstream: "bge", Model: "BAAI/bge-m3"}}},
			{Name: "embed-fallback", Kind: config.CapabilityEmbedding, Candidates: []config.Candidate{{Upstream: "bge", Model: "unavailable"}, {Upstream: "bge", Model: "BAAI/bge-m3"}}},
			{Name: "chat-default", Kind: config.CapabilityChat, Candidates: []config.Candidate{{Upstream: "chat", Model: "unused"}}},
		},
	}
	db := pgtest.Open(t)
	accounting := ledger.New(db)
	slots := upstreamslots.New(cfg.Upstreams)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	router := New(log, func(context.Context) error { return nil })
	clientAuth := Authenticate(identity.DefaultResolver{StaticToken: "door"})
	serviceAuth := Authenticate(identity.DefaultResolver{StaticToken: "door", KBServiceToken: "kb-token"})
	NewV1(log, route.New(cfg), proxy.New(slots), accounting).Register(router.Group("/v1", serviceAuth))
	RegisterAdmin(router.Group("/admin", clientAuth), admin.New(accounting, cfg, log))

	send := func(method, path, body, token string, parents ...string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+token)
		for _, parent := range parents {
			r.Header.Add("X-Parent-Request-Id", parent)
		}
		w := httptest.NewRecorder()
		router.ServeHTTP(w, r)
		return w
	}
	detail := func(id string) admin.RequestDetail {
		t.Helper()
		w := send("GET", "/admin/requests/"+id, "", "door")
		if w.Code != 200 {
			t.Fatalf("detail %s: %d %s", id, w.Code, w.Body)
		}
		var result admin.RequestDetail
		decode(t, w.Body.Bytes(), &result)
		return result
	}
	for _, model := range []string{"embed-default", "embed-fallback"} {
		t.Run(model, func(t *testing.T) {
			body := strings.Replace(embeddingBody, "embed-default", model, 1)
			w := send("POST", "/v1/embeddings", body, "door")
			if w.Code != 200 || w.Body.String() != embeddingResponse {
				t.Fatalf("%d %s", w.Code, w.Body)
			}
			got := detail(w.Header().Get("X-Request-Id"))
			r := got.Request
			if r.Kind != "embedding" || r.Status != call.RequestOK || r.Stream || r.UsageStatus == nil || *r.UsageStatus != "reported" || r.InputTokens == nil || *r.InputTokens != 5 || r.ParentRequestID != nil || r.CallerID != "me" {
				t.Fatalf("request: %+v", r)
			}
			if model == "embed-fallback" {
				if len(got.Attempts) != 2 || got.Attempts[0].Outcome != call.AttemptRetryableError || *got.Attempts[0].HTTPStatus != 502 || got.Attempts[1].Outcome != call.AttemptOK {
					t.Fatalf("attempts: %+v", got.Attempts)
				}
			} else if len(got.Attempts) != 1 || got.Attempts[0].Outcome != call.AttemptOK {
				t.Fatalf("attempts: %+v", got.Attempts)
			}
		})
	}
	t.Run("capacity", func(t *testing.T) {
		release, ok := slots.TryAcquire("bge")
		if !ok {
			t.Fatal("expected a free slot")
		}
		defer release()
		w := send("POST", "/v1/embeddings", embeddingBody, "door")
		if w.Code != 429 || !strings.Contains(w.Body.String(), `"code":"upstream_capacity"`) {
			t.Fatalf("%d %s", w.Code, w.Body)
		}
		got := detail(w.Header().Get("X-Request-Id"))
		if got.Request.Status != call.RequestRejected || got.Request.Kind != "embedding" || len(got.Attempts) != 0 {
			t.Fatalf("detail: %+v", got)
		}
	})

	parent := call.Call{ID: "completed-parent", Protocol: protocol.ProtocolChat, Capability: "chat-default", StartedAt: time.Now().Add(-time.Hour)}
	parentOwner := identity.Principal{ProjectID: "test-project", ConsumerID: "test-consumer"}
	if err := accounting.Start(t.Context(), parent, parentOwner, "", ""); err != nil {
		t.Fatal(err)
	}
	if err := accounting.Finish(parent, call.Outcome{Status: call.StatusSucceeded, EndedAt: parent.StartedAt.Add(time.Second)}, pricing.Snapshot{}); err != nil {
		t.Fatal(err)
	}
	t.Run("service attribution", func(t *testing.T) {
		var ids []string
		for range 2 {
			w := send("POST", "/v1/embeddings", embeddingBody, "kb-token", parent.ID)
			if w.Code != 200 {
				t.Fatalf("%d %s", w.Code, w.Body)
			}
			ids = append(ids, w.Header().Get("X-Request-Id"))
		}
		children := detail(parent.ID).Children
		if len(children) != 2 {
			t.Fatalf("children: %+v", children)
		}
		for i, child := range children {
			if child.ID != ids[i] || child.Kind != "embedding" || child.CallerID != "svc:kb" || child.ProjectID != parentOwner.ProjectID || child.ConsumerID != parentOwner.ConsumerID || child.ParentRequestID == nil || *child.ParentRequestID != parent.ID {
				t.Fatalf("child %d: %+v", i, child)
			}
		}
		if w := send("GET", "/admin/requests/"+parent.ID, "", "kb-token"); w.Code != 401 {
			t.Fatalf("service token accessed admin: %d", w.Code)
		}
	})

	for _, tc := range []struct {
		name, path, body, token string
		parents                 []string
		code                    string
	}{
		{"missing parent", "embeddings", embeddingBody, "kb-token", nil, "invalid_parent_request"},
		{"unknown parent", "embeddings", embeddingBody, "kb-token", []string{"missing"}, "invalid_parent_request"},
		{"client sets parent", "embeddings", embeddingBody, "door", []string{parent.ID}, "invalid_parent_request"},
		{"client sets empty parent", "embeddings", embeddingBody, "door", []string{""}, "invalid_parent_request"},
		{"duplicate parent", "embeddings", embeddingBody, "kb-token", []string{parent.ID, parent.ID}, "invalid_parent_request"},
		{"chat on embeddings", "embeddings", `{"model":"chat-default","input":"hello"}`, "door", nil, "capability_kind_mismatch"},
		{"embedding on chat", "chat/completions", `{"model":"embed-default","messages":[{"role":"user","content":"hello"}]}`, "door", nil, "capability_kind_mismatch"},
		{"embedding on responses", "responses", `{"model":"embed-default","input":"hello"}`, "door", nil, "capability_kind_mismatch"},
		{"streaming embedding", "embeddings", `{"model":"embed-default","input":"hello","stream":true}`, "door", nil, "invalid_request"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := send("POST", "/v1/"+tc.path, tc.body, tc.token, tc.parents...)
			var body struct {
				Error struct{ Code, Message string }
			}
			decode(t, w.Body.Bytes(), &body)
			if w.Code != 400 || body.Error.Code != tc.code {
				t.Fatalf("%d %s", w.Code, w.Body)
			}
			if tc.code == "capability_kind_mismatch" && (!strings.Contains(body.Error.Message, "chat") || !strings.Contains(body.Error.Message, "embedding")) {
				t.Fatalf("expected both capability kinds: %s", body.Error.Message)
			}
			if got := send("GET", "/admin/requests/"+w.Header().Get("X-Request-Id"), "", "door"); got.Code != 404 {
				t.Fatalf("rejected request reached the ledger: %d %s", got.Code, got.Body)
			}
		})
	}
}
