package proxy

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/gateway/internal/call"
	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/protocol"
	"github.com/tsukisic/gateway/internal/route"
	"github.com/tsukisic/gateway/internal/upstreamslots"
)

type failingWriter struct {
	header http.Header
	status int
	err    error
}

func (w *failingWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}
func (w *failingWriter) WriteHeader(code int) { w.status = code }
func (w *failingWriter) Write([]byte) (int, error) {
	return 0, w.err
}

func sseMetadataOnly(proto protocol.Protocol) string {
	if proto == protocol.ProtocolResponses {
		return "event: response.created\ndata: {\"type\":\"response.created\",\"sequence_number\":0,\"response\":{\"id\":\"r1\",\"status\":\"in_progress\",\"output\":[]}}\n\n"
	}
	return "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"},\"finish_reason\":null}]}\n\n"
}

func sseFirstContentTruncated(proto protocol.Protocol) string {
	if proto == protocol.ProtocolResponses {
		return sseMetadataOnly(proto) +
			"event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"sequence_number\":1,\"output_index\":0,\"content_index\":0,\"item_id\":\"i1\",\"delta\":\"hello\"}\n\n"
	}
	return sseMetadataOnly(proto) +
		"data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello\"},\"finish_reason\":null}]}\n\n"
}

func sseCompleteStream(proto protocol.Protocol) string {
	if proto == protocol.ProtocolResponses {
		return sseFirstContentTruncated(proto) +
			"event: response.completed\ndata: {\"type\":\"response.completed\",\"sequence_number\":2,\"response\":{\"id\":\"r1\",\"status\":\"completed\",\"output\":[{\"id\":\"i1\",\"type\":\"message\",\"role\":\"assistant\",\"status\":\"completed\",\"content\":[{\"type\":\"output_text\",\"text\":\"hello\",\"annotations\":[]}]}]}}\n\n"
	}
	return sseFirstContentTruncated(proto) +
		"data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n" +
		"data: [DONE]\n\n"
}

func TestDeliveryBoundarySameAndCrossProtocol(t *testing.T) {
	t.Setenv("TEST_DELIVERY_KEY", "fixture")

	pairs := []struct {
		entry  protocol.Protocol
		target protocol.Protocol
	}{
		{protocol.ProtocolChat, protocol.ProtocolChat},
		{protocol.ProtocolResponses, protocol.ProtocolResponses},
		{protocol.ProtocolChat, protocol.ProtocolResponses},
		{protocol.ProtocolResponses, protocol.ProtocolChat},
	}

	makeCand := func(id, url string, proto protocol.Protocol) route.Candidate {
		return route.Candidate{
			Model: "m-" + id,
			Upstream: config.Upstream{
				ID:             id,
				BaseURL:        url,
				Protocol:       proto,
				APIKeyEnv:      "TEST_DELIVERY_KEY",
				MaxConcurrency: 4,
			},
		}
	}

	newBoundaryProxy := func(cands ...route.Candidate) *Proxy {
		ups := make([]config.Upstream, len(cands))
		for i, c := range cands {
			ups[i] = c.Upstream
		}
		return New(upstreamslots.New(ups))
	}

	for _, pair := range pairs {
		pairName := fmt.Sprintf("%s_to_%s", pair.entry, pair.target)

		t.Run(pairName+"/metadata_only_switches_candidate", func(t *testing.T) {
			var firstCalls, secondCalls atomic.Int32
			first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				firstCalls.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = w.Write([]byte(sseMetadataOnly(pair.target)))
			}))
			defer first.Close()

			second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				secondCalls.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = w.Write([]byte(sseCompleteStream(pair.target)))
			}))
			defer second.Close()

			rec := httptest.NewRecorder()
			req := fallbackRequest(t, pair.entry, true)
			inv := call.Call{ID: "meta", Protocol: pair.entry, Capability: "cap", Stream: true, StartedAt: time.Unix(1, 0)}
			cands := []route.Candidate{
				makeCand("c1", first.URL, pair.target),
				makeCand("c2", second.URL, pair.target),
			}
			out := newBoundaryProxy(cands...).DispatchCandidates(rec, httptest.NewRequest("POST", "/", nil), inv, cands, req)

			if out.Status != call.StatusSucceeded {
				t.Fatalf("status=%s, want succeeded", out.Status)
			}
			if firstCalls.Load() != 1 || secondCalls.Load() != 1 || len(out.Attempts) != 2 {
				t.Fatalf("calls=(%d,%d) attempts=%d, want (1,1) attempts=2", firstCalls.Load(), secondCalls.Load(), len(out.Attempts))
			}
			body := rec.Body.String()
			if !strings.Contains(body, "hello") {
				t.Fatalf("expected second candidate content in body: %s", body)
			}
			if pair.entry == protocol.ProtocolChat && !strings.Contains(body, "data: [DONE]") {
				t.Fatalf("chat output missing [DONE]: %s", body)
			}
			if pair.entry == protocol.ProtocolResponses && !strings.Contains(body, "event: response.completed") {
				t.Fatalf("responses output missing response.completed: %s", body)
			}
		})

		t.Run(pairName+"/first_effective_content_completes_on_first_candidate", func(t *testing.T) {
			var firstCalls, secondCalls atomic.Int32
			first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				firstCalls.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = w.Write([]byte(sseCompleteStream(pair.target)))
			}))
			defer first.Close()
			second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				secondCalls.Add(1)
				w.WriteHeader(http.StatusInternalServerError)
			}))
			defer second.Close()

			rec := httptest.NewRecorder()
			req := fallbackRequest(t, pair.entry, true)
			inv := call.Call{ID: "ok", Protocol: pair.entry, Capability: "cap", Stream: true, StartedAt: time.Unix(1, 0)}
			cands := []route.Candidate{
				makeCand("c1", first.URL, pair.target),
				makeCand("c2", second.URL, pair.target),
			}
			out := newBoundaryProxy(cands...).DispatchCandidates(rec, httptest.NewRequest("POST", "/", nil), inv, cands, req)

			if out.Status != call.StatusSucceeded || out.FirstOutputAt == nil {
				t.Fatalf("status=%s firstOutputAt=%v, want succeeded + non-nil", out.Status, out.FirstOutputAt)
			}
			if firstCalls.Load() != 1 || secondCalls.Load() != 0 || len(out.Attempts) != 1 {
				t.Fatalf("calls=(%d,%d) attempts=%d, want (1,0) attempts=1", firstCalls.Load(), secondCalls.Load(), len(out.Attempts))
			}
			if !strings.Contains(rec.Body.String(), "hello") {
				t.Fatalf("missing delivered text in body: %s", rec.Body.String())
			}
		})

		t.Run(pairName+"/commit_write_failure_stops_switching", func(t *testing.T) {
			var firstCalls, secondCalls atomic.Int32
			first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				firstCalls.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = w.Write([]byte(sseCompleteStream(pair.target)))
			}))
			defer first.Close()
			second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				secondCalls.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = w.Write([]byte(sseCompleteStream(pair.target)))
			}))
			defer second.Close()

			fw := &failingWriter{err: errors.New("client socket reset")}
			req := fallbackRequest(t, pair.entry, true)
			inv := call.Call{ID: "write-fail", Protocol: pair.entry, Capability: "cap", Stream: true, StartedAt: time.Unix(1, 0)}
			cands := []route.Candidate{
				makeCand("c1", first.URL, pair.target),
				makeCand("c2", second.URL, pair.target),
			}
			out := newBoundaryProxy(cands...).DispatchCandidates(fw, httptest.NewRequest("POST", "/", nil), inv, cands, req)

			if out.Status != call.StatusClientWriteError {
				t.Fatalf("status=%s, want client_write_error", out.Status)
			}
			if firstCalls.Load() != 1 || secondCalls.Load() != 0 || len(out.Attempts) != 1 {
				t.Fatalf("must not switch after commit write failure: calls=(%d,%d) attempts=%d", firstCalls.Load(), secondCalls.Load(), len(out.Attempts))
			}
		})

		t.Run(pairName+"/upstream_drop_after_commit_writes_terminal_error_frame", func(t *testing.T) {
			var firstCalls, secondCalls atomic.Int32
			first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				firstCalls.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = w.Write([]byte(sseFirstContentTruncated(pair.target)))
			}))
			defer first.Close()
			second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				secondCalls.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = w.Write([]byte(sseCompleteStream(pair.target)))
			}))
			defer second.Close()

			rec := httptest.NewRecorder()
			req := fallbackRequest(t, pair.entry, true)
			inv := call.Call{ID: "drop-after", Protocol: pair.entry, Capability: "cap", Stream: true, StartedAt: time.Unix(1, 0)}
			cands := []route.Candidate{
				makeCand("c1", first.URL, pair.target),
				makeCand("c2", second.URL, pair.target),
			}
			out := newBoundaryProxy(cands...).DispatchCandidates(rec, httptest.NewRequest("POST", "/", nil), inv, cands, req)

			if out.Status != call.StatusBrokenStream || out.RequestStatus() != call.RequestBrokenAfterOutput {
				t.Fatalf("status=%s reqStatus=%s, want broken_stream / broken_after_output", out.Status, out.RequestStatus())
			}
			if firstCalls.Load() != 1 || secondCalls.Load() != 0 || len(out.Attempts) != 1 {
				t.Fatalf("must not switch after commit: calls=(%d,%d) attempts=%d", firstCalls.Load(), secondCalls.Load(), len(out.Attempts))
			}
			body := rec.Body.String()
			if !strings.Contains(body, "hello") {
				t.Fatalf("missing partial output before error frame: %s", body)
			}
			if pair.entry == protocol.ProtocolChat {
				if !strings.Contains(body, `"code":"`+string(protocol.StreamErrorBroken)+`"`) || strings.Contains(body, "data: [DONE]") {
					t.Fatalf("chat broken stream must append %s without [DONE]: %s", protocol.StreamErrorBroken, body)
				}
			} else {
				if !strings.Contains(body, "event: response.failed") || strings.Contains(body, "event: response.completed") {
					t.Fatalf("responses broken stream must append response.failed without response.completed: %s", body)
				}
			}
		})
	}
}
