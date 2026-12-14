package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/protocol/ir"
	"github.com/tsukisic/capgate/internal/protocol/sse"
	"github.com/tsukisic/capgate/internal/route"
	"github.com/tsukisic/capgate/internal/upstreamslots"
)

func TestForward(t *testing.T) {
	for _, stream := range []bool{true, false} {
		t.Run(fmt.Sprint(stream), func(t *testing.T) {
			t.Setenv("TEST_UPSTREAM_KEY", "test-key")
			payload := `{"usage":{"prompt_tokens":2,"completion_tokens":3,"total_tokens":5},"choices":[{"delta":{"content":"` + strings.Repeat("x", 100*1024) + `"},"message":{"content":"hello"}}]}`
			expected := payload
			if stream {
				expected = "data: " + payload + "\n\ndata: [DONE]\n\n"
			}
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer test-key" {
					t.Error("missing upstream authorization")
				}
				_, _ = io.WriteString(w, expected)
			}))
			defer upstream.Close()
			w := httptest.NewRecorder()
			outcome := newTestProxy().forwardSameProtocol(w, httptest.NewRequest("POST", "/", nil), call.Call{Stream: stream}, route.Candidate{Upstream: config.Upstream{BaseURL: upstream.URL, APIKeyEnv: "TEST_UPSTREAM_KEY"}}, []byte(`{}`), nil, nil)
			if w.Body.String() != expected || outcome.Status != call.StatusSucceeded || outcome.Usage == nil || outcome.Usage.TotalTokens != 5 || outcome.FirstOutputAt == nil {
				t.Fatalf("status=%s usage=%v bytes=%d", outcome.Status, outcome.Usage, w.Body.Len())
			}
		})
	}
}
func TestUpstreamAuthorization(t *testing.T) {
	var got []string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = append(got, r.Header.Get("Authorization"))
		_, _ = io.WriteString(w, `{"id":"x","choices":[],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)
	}))
	defer upstream.Close()
	t.Setenv("TEST_EMPTY_KEY", "")
	for _, tc := range []struct {
		name, env string
		want      call.Status
		header    string
	}{
		{"keyless upstream", "", call.StatusSucceeded, ""},
		{"configured but empty", "TEST_EMPTY_KEY", call.StatusUpstreamKeyMissing, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got = nil
			outcome := newTestProxy().forwardSameProtocol(httptest.NewRecorder(), httptest.NewRequest("POST", "/", nil), call.Call{}, route.Candidate{Upstream: config.Upstream{BaseURL: upstream.URL, APIKeyEnv: tc.env}}, []byte(`{}`), nil, nil)
			if outcome.Status != tc.want {
				t.Fatalf("status=%s, want %s", outcome.Status, tc.want)
			}
			if tc.want == call.StatusSucceeded && (len(got) != 1 || got[0] != tc.header) {
				t.Fatalf("authorization headers %q", got)
			}
			if tc.want != call.StatusSucceeded && len(got) != 0 {
				t.Fatalf("upstream called without a configured key: %q", got)
			}
		})
	}
}

func TestCancelUpstream(t *testing.T) {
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
	finished := make(chan call.Outcome, 1)
	go func() {
		finished <- newTestProxy().forwardSameProtocol(httptest.NewRecorder(), httptest.NewRequest("POST", "/", nil).WithContext(ctx), call.Call{Stream: true}, route.Candidate{Upstream: config.Upstream{BaseURL: upstream.URL, APIKeyEnv: "TEST_UPSTREAM_KEY"}}, []byte(`{}`), nil, nil)
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("not started")
	}
	cancel()
	select {
	case <-canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("upstream not canceled")
	}
	select {
	case out := <-finished:
		if out.Status != call.StatusClientCanceled {
			t.Fatal(out.Status)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("proxy did not return")
	}
}

func TestOversizedSSELine(t *testing.T) {
	t.Setenv("TEST_UPSTREAM_KEY", "test-key")
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "data: "+strings.Repeat("x", sse.MaxLineBytes+1024)+"\n\n")
	}))
	defer upstream.Close()
	out := newTestProxy().forwardSameProtocol(httptest.NewRecorder(), httptest.NewRequest("POST", "/", nil), call.Call{Stream: true}, route.Candidate{Upstream: config.Upstream{BaseURL: upstream.URL, APIKeyEnv: "TEST_UPSTREAM_KEY"}}, []byte(`{}`), nil, nil)
	if out.Status != call.StatusSSELineTooLarge {
		t.Fatalf("got %s", out.Status)
	}
}

func TestOversizedSSEFrame(t *testing.T) {
	t.Setenv("TEST_UPSTREAM_KEY", "test-key")
	line := "data: " + strings.Repeat("x", 1024*1024) + "\n"
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for range sse.MaxFrameBytes/(1024*1024) + 1 {
			_, _ = io.WriteString(w, line)
		}
	}))
	defer upstream.Close()
	out := newTestProxy().forwardSameProtocol(httptest.NewRecorder(), httptest.NewRequest("POST", "/", nil), call.Call{Stream: true}, route.Candidate{Upstream: config.Upstream{BaseURL: upstream.URL, APIKeyEnv: "TEST_UPSTREAM_KEY"}}, []byte(`{}`), nil, nil)
	if out.Status != call.StatusSSEFrameTooLarge {
		t.Fatalf("got %s", out.Status)
	}
}

func TestRequestDeadlineReason(t *testing.T) {
	t.Setenv("TEST_UPSTREAM_KEY", "fake")
	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	out := newTestProxy().forwardSameProtocol(httptest.NewRecorder(), httptest.NewRequest("POST", "/", nil).WithContext(ctx), call.Call{}, route.Candidate{Upstream: config.Upstream{BaseURL: "http://127.0.0.1:1", APIKeyEnv: "TEST_UPSTREAM_KEY"}}, []byte(`{}`), nil, nil)
	status, result, detail := out.Attempts[0].Terminal()
	if out.Status != call.StatusRequestTimeout || status != call.RequestUpstreamFailed || result != call.AttemptTimeout || detail != "request_timeout" {
		t.Fatalf("deadline: %+v, %s/%s/%s", out, status, result, detail)
	}
}

func TestRecordedResponses(t *testing.T) {
	t.Setenv("TEST_UPSTREAM_KEY", "fixture")
	for _, name := range []string{"text", "tool", "parallel", "reasoning", "length"} {
		t.Run(name, func(t *testing.T) {
			raw, err := os.ReadFile("../protocol/chat/testdata/chat/" + name + ".sse")
			if err != nil {
				t.Fatal(err)
			}
			var golden ir.Result
			expected, err := os.ReadFile("../protocol/chat/testdata/chat/" + name + ".result.json")
			if err != nil {
				t.Fatal(err)
			}
			if err = json.Unmarshal(expected, &golden); err != nil {
				t.Fatal(err)
			}
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write(raw) }))
			defer upstream.Close()
			w := httptest.NewRecorder()
			out := newTestProxy().forwardSameProtocol(w, httptest.NewRequest("POST", "/", nil), call.Call{Stream: true}, route.Candidate{Upstream: config.Upstream{BaseURL: upstream.URL, APIKeyEnv: "TEST_UPSTREAM_KEY"}}, []byte(`{}`), nil, nil)
			if !bytes.Equal(w.Body.Bytes(), raw) || out.Status != call.StatusSucceeded || out.FirstOutputAt == nil || out.Usage == nil || out.Usage.PromptTokens != golden.Usage.InputTokens || out.Usage.CompletionTokens != golden.Usage.OutputTokens || out.Usage.TotalTokens != golden.Usage.TotalTokens {
				t.Fatalf("observation: %+v", out)
			}
		})
	}
}
func TestFirstContentBoundary(t *testing.T) {
	t.Setenv("TEST_UPSTREAM_KEY", "fixture")
	for _, tc := range []struct {
		name, frame string
		content     bool
	}{
		{"role", `{"choices":[{"delta":{"role":"assistant","content":""}}]}`, false},
		{"usage", `{"usage":{"total_tokens":3}}`, false},
		{"text", `{"choices":[{"delta":{"content":"hello"}}]}`, true},
		{"reasoning", `{"choices":[{"delta":{"reasoning_content":"think"}}]}`, true},
		{"tool", `{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c","type":"function","function":{"name":"lookup"}}]}}]}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.WriteString(w, "data: "+tc.frame+"\r\n\r\ndata: [DONE]\r\n\r\n")
			}))
			defer upstream.Close()
			out := newTestProxy().forwardSameProtocol(httptest.NewRecorder(), httptest.NewRequest("POST", "/", nil), call.Call{Stream: true}, route.Candidate{Upstream: config.Upstream{BaseURL: upstream.URL, APIKeyEnv: "TEST_UPSTREAM_KEY"}}, []byte(`{}`), nil, nil)
			if out.Attempts[0].FirstByteAt == nil {
				t.Fatal("missing upstream first byte")
			}
			if (out.FirstOutputAt != nil) != tc.content {
				t.Fatalf("first content: %+v", out)
			}
		})
	}
}

func TestUndecodableFrameStillForwarded(t *testing.T) {
	t.Setenv("TEST_UPSTREAM_KEY", "test-key")
	body := "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"id\":\"c\",\"type\":\"function\",\"function\":{\"name\":\"f\"}}]}}]}\n\n" +
		"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":4,\"total_tokens\":7}}\n\n" +
		"data: [DONE]\n\n"
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, body) }))
	defer upstream.Close()
	writer := httptest.NewRecorder()
	out := newTestProxy().forwardSameProtocol(writer, httptest.NewRequest("POST", "/", nil), call.Call{Stream: true}, route.Candidate{Upstream: config.Upstream{BaseURL: upstream.URL, APIKeyEnv: "TEST_UPSTREAM_KEY", Protocol: protocol.ProtocolChat}}, []byte(`{}`), nil, nil)
	if out.Status != call.StatusSucceeded || writer.Body.String() != body || out.Usage == nil || out.Usage.TotalTokens != 7 {
		t.Fatalf("%s usage=%+v body=%q", out.Status, out.Usage, writer.Body.String())
	}
}

// newTestProxy provides slots for the upstream IDs used by the proxy fixtures.
func newTestProxy() *Proxy {
	return New(upstreamslots.New([]config.Upstream{
		{MaxConcurrency: 1},
		{ID: "chat", MaxConcurrency: 1},
		{ID: "responses", MaxConcurrency: 1},
	}))
}

func TestTransportConnectionPoolConfig(t *testing.T) {
	p := New(upstreamslots.New(nil))
	tr, ok := p.client.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("expected *http.Transport, got %T", p.client.Transport)
	}
	if tr.MaxIdleConns != 512 || tr.MaxIdleConnsPerHost != 128 || tr.IdleConnTimeout != 90*time.Second || tr.ResponseHeaderTimeout != 60*time.Second {
		t.Fatalf("unexpected transport pool config: maxIdle=%d maxIdlePerHost=%d idleTimeout=%s headerTimeout=%s",
			tr.MaxIdleConns, tr.MaxIdleConnsPerHost, tr.IdleConnTimeout, tr.ResponseHeaderTimeout)
	}
	p.WithMaxIdleConnsPerHost(64)
	if tr.MaxIdleConnsPerHost != 64 || tr.MaxIdleConns != 512 {
		t.Fatalf("after 64: maxIdle=%d maxIdlePerHost=%d", tr.MaxIdleConns, tr.MaxIdleConnsPerHost)
	}
	p.WithMaxIdleConnsPerHost(256)
	if tr.MaxIdleConnsPerHost != 256 || tr.MaxIdleConns != 1024 {
		t.Fatalf("after 256: maxIdle=%d maxIdlePerHost=%d", tr.MaxIdleConns, tr.MaxIdleConnsPerHost)
	}
}
