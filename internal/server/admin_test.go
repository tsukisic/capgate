package server

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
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
)

func TestReadAPI(t *testing.T) {
	db := pgtest.Open(t)
	l := ledger.New(db)
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, id := range []string{"a", "b", "c"} {
		client := "pi"
		trace := "trace"
		if id == "a" {
			client = "curl"
			trace = "other"
		}
		c := call.Call{ID: id, Capability: "chat-default", Protocol: protocol.ProtocolChat, StartedAt: now}
		if err := l.Start(t.Context(), c, identity.Principal{ProjectID: "default", ConsumerID: "me"}, client, trace); err != nil {
			t.Fatal(err)
		}
		out := call.Outcome{Usage: &call.Usage{PromptTokens: 3, CompletionTokens: 7}, FirstOutputAt: &now, EndedAt: now.Add(time.Second), Attempts: []call.Attempt{{Upstream: "test", Model: "flash", Protocol: "chat", HTTPStatus: 200, Status: call.StatusSucceeded, StartedAt: now, FirstByteAt: &now, FirstOutputAt: &now, EndedAt: now.Add(time.Second)}}}
		if id == "c" {
			out.Attempts = append(out.Attempts, out.Attempts[0])
		}
		if err := l.Finish(c, out, pricing.Snapshot{}); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("ADMIN_TEST_KEY", "secret-must-never-appear")
	cfg := config.Config{Upstreams: []config.Upstream{{ID: "test", BaseURL: "https://example.com/v1", Protocol: "chat", APIKeyEnv: "ADMIN_TEST_KEY", MaxConcurrency: 2}}, Capabilities: []config.Capability{{Name: "chat-default", Kind: "chat", Candidates: []config.Candidate{{Upstream: "test", Model: "flash"}}}}}
	var logs bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&logs, nil))
	r := New(log, func(context.Context) error { return nil })
	RegisterAdmin(r.Group("/admin", Authenticate(identity.DefaultResolver{StaticToken: "door"})), admin.New(l, cfg, log))
	get := func(path, token string, want int) []byte {
		t.Helper()
		req := httptest.NewRequest("GET", "/admin/"+path, nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("%s: %d %s", path, w.Code, w.Body.String())
		}
		if want == 500 {
			var entry struct {
				Level, Msg, Error string
				RequestID         string `json:"request_id"`
			}
			found := false
			for line := range strings.SplitSeq(strings.TrimSpace(logs.String()), "\n") {
				if err := json.Unmarshal([]byte(line), &entry); err != nil {
					t.Fatal(err)
				}
				if entry.Level == "ERROR" && entry.Msg == "admin request query failed" && entry.Error != "" && entry.RequestID == w.Header().Get("X-Request-Id") && entry.RequestID != "" {
					found = true
				}
			}
			if !found {
				t.Fatalf("missing correlated query error: %s", logs.String())
			}
		}
		return w.Body.Bytes()
	}
	for _, path := range []string{"requests", "requests/c", "capabilities"} {
		get(path, "", 401)
		get(path, "wrong", 401)
	}
	var page admin.RequestList
	decode(t, get("requests?limit=1", "door", 200), &page)
	if len(page.Items) != 1 || page.Items[0].ID != "c" || page.NextCursor == "" {
		t.Fatalf("%+v", page)
	}
	decode(t, get("requests?limit=1&cursor="+url.QueryEscape(page.NextCursor), "door", 200), &page)
	if len(page.Items) != 1 || page.Items[0].ID != "b" {
		t.Fatalf("%+v", page)
	}
	for query, want := range map[string]int{"client=pi": 2, "client=curl": 1, "consumer_id=me": 3, "consumer_id=absent": 0, "trace_id=trace": 2, "since=2026-01-01T00:00:01Z": 0, "client=pi&trace_id=other": 0} {
		decode(t, get("requests?"+query, "door", 200), &page)
		if len(page.Items) != want {
			t.Fatalf("%s: %+v", query, page)
		}
	}
	for _, query := range []string{"limit=0", "limit=101", "limit=no", "cursor=bad", "since=yesterday", "client=", "client=a&client=b", "unknown=a"} {
		raw := get("requests?"+query, "door", 400)
		if !strings.Contains(string(raw), `"field"`) {
			t.Fatal(string(raw))
		}
	}
	if raw := get("requests/missing", "door", 404); string(raw) != `{"error":"request not found"}` {
		t.Fatalf("unexpected 404 body: %s", raw)
	}
	child := call.Call{ID: "embed-child", Capability: "embed-default", Protocol: protocol.ProtocolEmbedding, StartedAt: now.Add(2 * time.Second)}
	caller := identity.Principal{ProjectID: "default", ConsumerID: "me", CallerID: identity.KBCallerID, ParentRequestID: new("c")}
	if err := l.Start(t.Context(), child, caller, "kb", "trace"); err != nil {
		t.Fatal(err)
	}
	if err := l.Finish(child, call.Outcome{Status: call.StatusSucceeded, Usage: &call.Usage{PromptTokens: 4}, EndedAt: now.Add(3 * time.Second)}, pricing.Snapshot{}); err != nil {
		t.Fatal(err)
	}
	var detail admin.RequestDetail
	decode(t, get("requests/c", "door", 200), &detail)
	if len(detail.Attempts) != 2 || detail.Attempts[0].HTTPStatus == nil || *detail.Attempts[0].HTTPStatus != 200 || detail.Request.Status != call.RequestOK || *detail.Request.InputTokens != 3 {
		t.Fatalf("%+v", detail)
	}
	// Committed JSON is checked against real endpoint serialization; TypeScript imports it with satisfies.
	for name, path := range map[string]string{"requests": "requests?client=curl", "detail": "requests/c", "capabilities": "capabilities"} {
		raw := get(path, "door", 200)
		if strings.Contains(string(raw), "secret-must-never-appear") || strings.Contains(string(raw), "door") {
			t.Fatal("credential leaked")
		}
		var value any
		if err := json.Unmarshal(raw, &value); err != nil {
			t.Fatal(err)
		}
		pretty, _ := json.MarshalIndent(value, "", "  ")
		responseType := map[string]string{"requests": "RequestList", "detail": "RequestDetail", "capabilities": "Capabilities"}[name]
		pretty = []byte("import type { " + responseType + " } from \"../index\";\nexport default " + string(pretty) + " satisfies " + responseType + ";\n")
		file := filepath.Join("../../web/src/api/fixtures", name+".ts")
		if os.Getenv("UPDATE_ADMIN_FIXTURES") == "1" {
			if err := os.MkdirAll(filepath.Dir(file), 0755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(file, pretty, 0644); err != nil {
				t.Fatal(err)
			}
		}
		expected, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if string(expected) != string(pretty) {
			t.Fatalf("%s contract changed; regenerate fixtures and typecheck", name)
		}
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	if err := pool.Close(); err != nil {
		t.Fatal(err)
	}
	get("requests", "door", 500)
	get("requests/c", "door", 500)
}

func decode(t *testing.T, data []byte, target any) {
	t.Helper()
	if err := json.Unmarshal(data, target); err != nil {
		t.Fatal(err)
	}
}
