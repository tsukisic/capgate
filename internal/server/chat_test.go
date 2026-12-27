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

	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/proxy"
	"github.com/tsukisic/capgate/internal/route"
	"github.com/tsukisic/capgate/internal/upstreamslots"
)

func TestChatRoutes(t *testing.T) {
	t.Setenv("CHAT_TEST_KEY", "secret")
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if string(body["model"]) != `"actual-model"` || !strings.Contains(string(body["tools"]), "read") || string(body["custom_field"]) != `true` {
			t.Errorf("unexpected request: %s", body)
		}
		if r.Header.Get("Authorization") != "Bearer secret" {
			t.Error("wrong credentials")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"choices":[],"usage":{"total_tokens":5}}`)
	}))
	defer upstream.Close()
	cfg := config.Config{Upstreams: []config.Upstream{{MaxConcurrency: 1, ID: "up", BaseURL: upstream.URL, Protocol: "chat", APIKeyEnv: "CHAT_TEST_KEY"}}, Capabilities: []config.Capability{{Name: "public-model", Kind: "chat", Candidates: []config.Candidate{{Upstream: "up", Model: "actual-model"}}}}}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	r := New(log, func(context.Context) error { return nil })
	mountTestV1(r, NewV1(log, route.New(cfg), proxy.New(upstreamslots.New(cfg.Upstreams)), ledger.New(pgtest.Open(t))))
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest("GET", "/v1/models", nil))
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"id":"public-model"`) {
		t.Fatal(w.Body.String())
	}
	for _, tc := range []struct {
		body   string
		status int
	}{
		{`{"model":"public-model","messages":[{"role":"user","content":"hello"}],"tools":[{"type":"function","function":{"name":"read"}}],"custom_field":true}`, 200},
		{`{"model":"missing","messages":[{"role":"user","content":"hello"}]}`, 404},
		{`{"model":"public-model","stream":"yes"}`, 400},
		{`{`, 400},
	} {
		w = httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(tc.body)))
		if w.Code != tc.status {
			t.Fatalf("%s: got %d", tc.body, w.Code)
		}
	}
}

// failedBody simulates a request connection that fails while reading its body.
type failedBody struct{}

func (failedBody) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }
func (failedBody) Close() error             { return nil }

func TestV1BodyReadErrors(t *testing.T) {
	t.Parallel()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	r := New(log, func(context.Context) error { return nil })
	mountTestV1(r, NewV1(log, route.New(config.Config{}), proxy.New(upstreamslots.New(nil)), ledger.New(nil)))
	for _, path := range []string{"/v1/chat/completions", "/v1/responses"} {
		for _, tc := range []struct {
			name    string
			body    func() io.Reader
			status  int
			code    string
			message string
		}{
			{"connection failure", func() io.Reader { return failedBody{} }, http.StatusBadRequest, "invalid_request", io.ErrUnexpectedEOF.Error()},
			{"limit exceeded", func() io.Reader {
				return strings.NewReader(strings.Repeat("x", maxRequestBytes+1))
			}, http.StatusRequestEntityTooLarge, "request_too_large", (&http.MaxBytesError{Limit: maxRequestBytes}).Error()},
		} {
			t.Run(path+"/"+tc.name, func(t *testing.T) {
				w := httptest.NewRecorder()
				r.ServeHTTP(w, httptest.NewRequest("POST", path, tc.body()))
				var body struct {
					Error struct{ Code, Message, Type string }
				}
				if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
					t.Fatal(err)
				}
				if w.Code != tc.status || body.Error.Code != tc.code || body.Error.Message != tc.message || body.Error.Type != "gateway_error" {
					t.Fatalf("got %d %s", w.Code, w.Body.String())
				}
			})
		}
	}
}

func TestStreamUsageInjection(t *testing.T) {
	t.Setenv("CHAT_TEST_KEY", "secret")
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			StreamOptions map[string]any `json:"stream_options"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if body.StreamOptions["include_usage"] != true || body.StreamOptions["custom"] != "keep" {
			t.Errorf("options: %v", body.StreamOptions)
		}
		_, _ = io.WriteString(w, "data: {\"usage\":{\"prompt_tokens\":3}}\n\ndata: [DONE]\n\n")
	}))
	defer up.Close()
	cfg := config.Config{Upstreams: []config.Upstream{{MaxConcurrency: 1, ID: "up", BaseURL: up.URL, Protocol: "chat", APIKeyEnv: "CHAT_TEST_KEY"}}, Capabilities: []config.Capability{{Name: "chat", Kind: "chat", Candidates: []config.Candidate{{Upstream: "up", Model: "actual"}}}}}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	r := New(log, func(context.Context) error { return nil })
	mountTestV1(r, NewV1(log, route.New(cfg), proxy.New(upstreamslots.New(cfg.Upstreams)), ledger.New(pgtest.Open(t))))
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"chat","messages":[{"role":"user","content":"hello"}],"stream":true,"stream_options":{"include_usage":false,"custom":"keep"}}`)))
	if !strings.Contains(w.Body.String(), "prompt_tokens") || !strings.Contains(w.Body.String(), "[DONE]") {
		t.Fatal(w.Body.String())
	}
}

func TestChatParseErrorLocation(t *testing.T) {
	t.Parallel()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	router := New(log, func(context.Context) error { return nil })
	mountTestV1(router, NewV1(log, route.New(config.Config{}), proxy.New(upstreamslots.New(nil)), ledger.New(nil)))
	writer := httptest.NewRecorder()
	router.ServeHTTP(writer, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":[{"type":"unknown"}]}]}`)))
	if writer.Code != 400 || !strings.Contains(writer.Body.String(), "messages[0]: content: [0].type") {
		t.Fatalf("%d %s", writer.Code, writer.Body.String())
	}
}
