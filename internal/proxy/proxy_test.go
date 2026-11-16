package proxy

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/gateway/internal/call"
	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/route"
)

func TestForward(t *testing.T) {
	for _, stream := range []bool{true, false} {
		t.Run(fmt.Sprint(stream), func(t *testing.T) {
			t.Setenv("TEST_UPSTREAM_KEY", "test-key")
			payload := `{"usage":{"prompt_tokens":2,"completion_tokens":3,"total_tokens":5},"text":"` + strings.Repeat("x", 100*1024) + `"}`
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
			outcome := New().Forward(w, httptest.NewRequest("POST", "/", nil), call.Call{Stream: stream}, route.Candidate{Upstream: config.Upstream{BaseURL: upstream.URL, APIKeyEnv: "TEST_UPSTREAM_KEY"}}, []byte(`{}`))
			if w.Body.String() != expected || outcome.Status != call.StatusSucceeded || outcome.Usage == nil || outcome.Usage.TotalTokens != 5 || outcome.FirstByteAt == nil {
				t.Fatalf("status=%s usage=%v bytes=%d", outcome.Status, outcome.Usage, w.Body.Len())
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
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	finished := make(chan call.Outcome, 1)
	go func() {
		finished <- New().Forward(httptest.NewRecorder(), httptest.NewRequest("POST", "/", nil).WithContext(ctx), call.Call{Stream: true}, route.Candidate{Upstream: config.Upstream{BaseURL: upstream.URL, APIKeyEnv: "TEST_UPSTREAM_KEY"}}, []byte(`{}`))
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
		_, _ = io.WriteString(w, "data: "+strings.Repeat("x", MaxSSELineBytes+1024)+"\n\n")
	}))
	defer upstream.Close()
	out := New().Forward(httptest.NewRecorder(), httptest.NewRequest("POST", "/", nil), call.Call{Stream: true}, route.Candidate{Upstream: config.Upstream{BaseURL: upstream.URL, APIKeyEnv: "TEST_UPSTREAM_KEY"}}, []byte(`{}`))
	if out.Status != call.StatusSSELineTooLarge {
		t.Fatalf("got %s", out.Status)
	}
}

func TestRequestDeadlineReason(t *testing.T) {
	t.Setenv("TEST_UPSTREAM_KEY", "fake")
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	out := New().Forward(httptest.NewRecorder(), httptest.NewRequest("POST", "/", nil).WithContext(ctx), call.Call{}, route.Candidate{Upstream: config.Upstream{BaseURL: "http://127.0.0.1:1", APIKeyEnv: "TEST_UPSTREAM_KEY"}}, []byte(`{}`))
	status, result, detail := out.Attempts[0].Terminal()
	if out.Status != call.StatusRequestTimeout || status != call.RequestUpstreamFailed || result != call.AttemptTimeout || detail != "request_timeout" {
		t.Fatalf("deadline: %+v, %s/%s/%s", out, status, result, detail)
	}
}
