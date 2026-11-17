package proxy

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/tsukisic/gateway/internal/call"
	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/protocol"
	"github.com/tsukisic/gateway/internal/route"
)

const contentFrame = "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n"

func TestCapacityDuringStream(t *testing.T) {
	t.Setenv("TEST_FALLBACK_KEY", "fixture")
	started, finish := make(chan struct{}), make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = io.WriteString(w, contentFrame)
		w.(http.Flusher).Flush()
		close(started)
		<-finish
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer up.Close()
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, contentFrame+"data: [DONE]\n\n")
	}))
	defer good.Close()
	first := fallbackCandidate(up.URL, protocol.ProtocolChat)
	second := fallbackCandidate(good.URL, protocol.ProtocolChat)
	second.Upstream.ID = "second"
	first.Upstream.MaxConcurrency = 1
	second.Upstream.MaxConcurrency = 1
	p := New().WithUpstreamLeases(NewUpstreamLimits([]config.Upstream{first.Upstream, second.Upstream}))
	request := fallbackRequest(t, protocol.ProtocolChat, true)
	done := make(chan call.Outcome, 1)
	go func() {
		done <- p.DispatchCandidates(httptest.NewRecorder(), httptest.NewRequest("POST", "/", nil), call.Call{Protocol: protocol.ProtocolChat, Stream: true}, []route.Candidate{first}, request)
	}()
	<-started
	for _, entry := range []protocol.Protocol{protocol.ProtocolChat, protocol.ProtocolResponses} {
		w := httptest.NewRecorder()
		out := p.DispatchCandidates(w, httptest.NewRequest("POST", "/", nil), call.Call{Protocol: entry, Stream: true}, []route.Candidate{first}, fallbackRequest(t, entry, true))
		if w.Code != 429 || !strings.Contains(w.Body.String(), `"code":"upstream_capacity"`) || len(out.Attempts) != 0 || out.RequestStatus() != call.RequestRejected {
			t.Fatalf("%+v %d %s", out, w.Code, w.Body.String())
		}
	}
	// More than three full candidates must not hide the usable candidate.
	w := httptest.NewRecorder()
	out := p.DispatchCandidates(w, httptest.NewRequest("POST", "/", nil), call.Call{Protocol: protocol.ProtocolChat, Stream: true}, []route.Candidate{first, first, first, first, second}, request)
	if out.Status != call.StatusSucceeded || len(out.Attempts) != 1 || out.Attempts[0].Upstream != "second" {
		t.Fatalf("%+v", out)
	}
	close(finish)
	if out := <-done; out.Status != call.StatusSucceeded {
		t.Fatal(out)
	}
}

func TestSlotsReleasedAfterAttempt(t *testing.T) {
	t.Setenv("TEST_FALLBACK_KEY", "fixture")
	for _, mode := range []string{"success", "failure", "broken", "client", "shutdown"} {
		t.Run(mode, func(t *testing.T) {
			started := make(chan struct{}, 1)
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				if mode == "failure" {
					w.WriteHeader(500)
					return
				}
				_, _ = io.WriteString(w, contentFrame)
				w.(http.Flusher).Flush()
				if mode == "client" || mode == "shutdown" {
					started <- struct{}{}
					<-r.Context().Done()
					return
				}
				if mode == "success" {
					_, _ = io.WriteString(w, "data: [DONE]\n\n")
				}
			}))
			defer up.Close()
			candidate := fallbackCandidate(up.URL, protocol.ProtocolChat)
			candidate.Upstream.MaxConcurrency = 1
			p := New().WithUpstreamLeases(NewUpstreamLimits([]config.Upstream{candidate.Upstream}))
			request := fallbackRequest(t, protocol.ProtocolChat, true)
			for i := 0; i < 5; i++ {
				ctx, cancel := context.WithCancelCause(context.Background())
				done := make(chan call.Outcome, 1)
				go func() {
					done <- p.DispatchCandidates(httptest.NewRecorder(), httptest.NewRequest("POST", "/", nil).WithContext(ctx), call.Call{Protocol: protocol.ProtocolChat, Stream: true}, []route.Candidate{candidate}, request)
				}()
				if mode == "client" || mode == "shutdown" {
					<-started
					cause := error(context.Canceled)
					if mode == "shutdown" {
						cause = call.ErrShutdown
					}
					cancel(cause)
				}
				out := <-done
				cancel(nil)
				if len(out.Attempts) != 1 {
					t.Fatalf("iteration %d: %+v", i, out)
				}
				want := map[string]call.Status{"success": call.StatusSucceeded, "failure": call.StatusUpstreamError, "broken": call.StatusBrokenStream, "client": call.StatusClientCanceled, "shutdown": call.StatusBrokenStream}[mode]
				if out.Status != want {
					t.Fatalf("%+v", out)
				}
			}
		})
	}
}

func TestConcurrentAdmission(t *testing.T) {
	limits := NewUpstreamLimits([]config.Upstream{{ID: "up", MaxConcurrency: 1}})
	var wg sync.WaitGroup
	for i := 0; i < 40; i++ {
		wg.Go(func() {
			for j := 0; j < 100; j++ {
				release, ok := limits.TryAcquire("up")
				if ok {
					release()
					release()
				}
			}
		})
	}
	wg.Wait()
	release, ok := limits.TryAcquire("up")
	if !ok {
		t.Fatal("slot leaked")
	}
	defer release()
	if _, ok := limits.TryAcquire("up"); ok {
		t.Fatal(fmt.Errorf("capacity exceeded"))
	}
}

func TestCapacitySkipPreservesLastFailure(t *testing.T) {
	t.Setenv("TEST_FALLBACK_KEY", "fixture")
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(503)
		_, _ = io.WriteString(w, `{"error":{"message":"unavailable"}}`)
	}))
	defer up.Close()
	candidate := fallbackCandidate(up.URL, protocol.ProtocolChat)
	candidate.Upstream.MaxConcurrency = 1
	full := candidate
	full.Upstream.ID = "full"
	leases := NewUpstreamLimits([]config.Upstream{candidate.Upstream, full.Upstream})
	release, ok := leases.TryAcquire("full")
	if !ok {
		t.Fatal("acquire")
	}
	defer release()
	w := httptest.NewRecorder()
	out := New().WithUpstreamLeases(leases).DispatchCandidates(w, httptest.NewRequest("POST", "/", nil), call.Call{Protocol: protocol.ProtocolChat}, []route.Candidate{full, candidate, full}, fallbackRequest(t, protocol.ProtocolChat, false))
	if w.Code != 503 || len(out.Attempts) != 1 || out.Status != call.StatusUpstreamError || !strings.Contains(w.Body.String(), "unavailable") {
		t.Fatalf("%+v %d %s", out, w.Code, w.Body.String())
	}
}
