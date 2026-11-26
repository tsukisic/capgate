package proxy

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/gateway/internal/call"
	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/protocol"
	"github.com/tsukisic/gateway/internal/protocol/chat"
	"github.com/tsukisic/gateway/internal/protocol/responses"
	"github.com/tsukisic/gateway/internal/route"
)

func TestResponsesReplay(t *testing.T) {
	t.Setenv("TEST_UPSTREAM_KEY", "test-key")
	recording, err := os.ReadFile("../protocol/chat/testdata/chat/text.sse")
	if err != nil {
		t.Fatal(err)
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write(recording) }))
	defer upstream.Close()
	for _, stream := range []bool{false, true} {
		writer := httptest.NewRecorder()
		out := newTestProxy().forwardCrossProtocol(httptest.NewRequest("POST", "/", nil), route.Candidate{Upstream: config.Upstream{BaseURL: upstream.URL, APIKeyEnv: "TEST_UPSTREAM_KEY", Protocol: "chat"}}, []byte(`{}`), chat.EventReader{}, stream, responses.NewOutput(writer, stream, "test", "m", time.Now().Unix(), nil), nil)
		if out.Status != call.StatusSucceeded || out.Usage == nil || out.Usage.TotalTokens == 0 || out.FirstOutputAt == nil || out.Attempts[0].FirstByteAt == nil || out.FirstOutputAt.Before(*out.Attempts[0].FirstByteAt) {
			t.Fatalf("%+v", out)
		}
		if !strings.Contains(writer.Body.String(), `"status":"completed"`) {
			t.Fatal(writer.Body.String())
		}
	}
}

func TestResponsesCancel(t *testing.T) {
	t.Setenv("TEST_UPSTREAM_KEY", "test-key")
	started := make(chan struct{})
	canceled := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "data: {}\n\n")
		w.(http.Flusher).Flush()
		close(started)
		<-r.Context().Done()
		close(canceled)
	}))
	defer upstream.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan call.Outcome, 1)
	go func() {
		done <- newTestProxy().forwardCrossProtocol(httptest.NewRequest("POST", "/", nil).WithContext(ctx), route.Candidate{Upstream: config.Upstream{BaseURL: upstream.URL, APIKeyEnv: "TEST_UPSTREAM_KEY"}}, []byte(`{}`), chat.EventReader{}, true, responses.NewOutput(httptest.NewRecorder(), true, "test", "m", time.Now().Unix(), nil), nil)
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("upstream start timeout")
	}
	cancel()
	select {
	case <-canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("upstream cancel timeout")
	}
	select {
	case out := <-done:
		if out.Status != call.StatusClientCanceled {
			t.Fatal(out.Status)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("proxy return timeout")
	}
}

func TestCrossUpstreamErrorMessage(t *testing.T) {
	t.Setenv("TEST_UPSTREAM_KEY", "test-key")
	for _, tc := range []struct{ name, body, want string }{
		{"message", `{"error":{"message":"context length exceeded"}}`, "context length exceeded"},
		{"missing", `{"error":{}}`, "Bad Request"},
		{"oversized", strings.Repeat("x", maxErrorBodyBytes+1), "Bad Request"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(400); _, _ = io.WriteString(w, tc.body) }))
			defer upstream.Close()
			writer := httptest.NewRecorder()
			out := newTestProxy().DispatchCandidates(writer, httptest.NewRequest("POST", "/", nil), call.Call{Protocol: protocol.ProtocolResponses, Stream: true}, []route.Candidate{{Upstream: config.Upstream{BaseURL: upstream.URL, Protocol: protocol.ProtocolChat, APIKeyEnv: "TEST_UPSTREAM_KEY"}}}, fallbackRequest(t, protocol.ProtocolResponses, true))
			if out.Status != call.StatusUpstreamError || writer.Code != 400 || !strings.Contains(writer.Body.String(), tc.want) || out.Attempts[0].FirstByteAt == nil {
				t.Fatalf("%+v HTTP %d %s", out, writer.Code, writer.Body.String())
			}
		})
	}
}

func TestCrossFailureBeforeClientOutput(t *testing.T) {
	t.Setenv("TEST_UPSTREAM_KEY", "test-key")
	text := `data: {"choices":[{"index":0,"delta":{"content":"partial"},"finish_reason":null}]}` + "\n\n"
	for _, tc := range []struct {
		name   string
		stream bool
		body   string
		want   int
	}{
		{"non-stream truncated", false, text, http.StatusBadGateway},
		{"stream empty", true, "", http.StatusBadGateway},
		{"stream partial", true, text, http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, tc.body) }))
			defer upstream.Close()
			writer := httptest.NewRecorder()
			out := newTestProxy().DispatchCandidates(writer, httptest.NewRequest("POST", "/", nil), call.Call{Protocol: protocol.ProtocolResponses, Stream: tc.stream}, []route.Candidate{{Upstream: config.Upstream{BaseURL: upstream.URL, Protocol: protocol.ProtocolChat, APIKeyEnv: "TEST_UPSTREAM_KEY"}}}, fallbackRequest(t, protocol.ProtocolResponses, tc.stream))
			if out.Status != call.StatusBrokenStream || writer.Code != tc.want {
				t.Fatalf("%s HTTP %d %s", out.Status, writer.Code, writer.Body.String())
			}
			if tc.want == http.StatusBadGateway && (out.FirstOutputAt != nil || out.RequestStatus() != call.RequestUpstreamFailed || !out.Attempts[0].Retryable()) {
				t.Fatalf("private response classified as delivered: %+v", out)
			}
			if tc.want == http.StatusBadGateway && !strings.Contains(writer.Body.String(), `"code":"upstream_error"`) {
				t.Fatalf("error body: %s", writer.Body.String())
			}
		})
	}
}

func TestNonStreamShortBodyWithValidJSON(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "1024")
		_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"partial"}}]}`)
	}))
	defer up.Close()
	candidate := route.Candidate{Upstream: config.Upstream{Protocol: protocol.ProtocolChat, BaseURL: up.URL}}
	writer := httptest.NewRecorder()
	out := newTestProxy().DispatchCandidates(writer, httptest.NewRequest("POST", "/", nil), call.Call{Protocol: protocol.ProtocolChat}, []route.Candidate{candidate}, fallbackRequest(t, protocol.ProtocolChat, false))
	if out.FirstOutputAt != nil || !out.Attempts[0].Retryable() || writer.Code != http.StatusBadGateway {
		t.Fatalf("outcome=%+v HTTP %d", out, writer.Code)
	}
}
