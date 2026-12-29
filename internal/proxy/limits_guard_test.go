package proxy

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/route"
)

func TestNonStreamResponseBodyLimit(t *testing.T) {
	t.Parallel()

	t.Run("2xx_over_limit_fails_over_before_commit", func(t *testing.T) {
		t.Parallel()
		oversized := `{"choices":[{"message":{"content":"` + strings.Repeat("x", 1024) + `"}}]}`
		bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, oversized)
		}))
		defer bad.Close()
		good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)
		}))
		defer good.Close()
		badCandidate := makeHardeningCandidate("bad", bad.URL, protocol.ProtocolChat)
		goodCandidate := makeHardeningCandidate("good", good.URL, protocol.ProtocolChat)
		p := newHardeningProxy(badCandidate, goodCandidate)
		p.maxResponseBodyBytes = 256
		request := fallbackRequest(t, protocol.ProtocolChat, false)
		invocation := call.Call{Protocol: protocol.ProtocolChat, StartedAt: time.Now()}

		rec := httptest.NewRecorder()
		out := p.DispatchCandidates(rec, httptest.NewRequest(http.MethodPost, "/", nil), invocation, []route.Candidate{badCandidate, goodCandidate}, request)
		if out.Status != call.StatusSucceeded || len(out.Attempts) != 2 || out.Attempts[0].Status != call.StatusUpstreamError || out.Attempts[0].FirstOutputAt != nil {
			t.Fatalf("failover outcome = %+v", out)
		}
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "ok") || strings.Contains(rec.Body.String(), "xxxx") {
			t.Fatalf("failover response: code=%d body=%q", rec.Code, rec.Body.String())
		}

		recSingle := httptest.NewRecorder()
		outSingle := p.DispatchCandidates(recSingle, httptest.NewRequest(http.MethodPost, "/", nil), invocation, []route.Candidate{badCandidate}, request)
		if outSingle.Status != call.StatusUpstreamError || recSingle.Code != http.StatusBadGateway || strings.Contains(recSingle.Body.String(), "xxxx") {
			t.Fatalf("single candidate: outcome=%+v code=%d body=%q", outSingle, recSingle.Code, recSingle.Body.String())
		}
	})

	t.Run("non_2xx_error_body_bounded", func(t *testing.T) {
		t.Parallel()
		huge := strings.Repeat("e", maxErrorBodyBytes*3)
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, huge)
		}))
		defer up.Close()
		candidate := makeHardeningCandidate("bad", up.URL, protocol.ProtocolChat)
		p := newHardeningProxy(candidate)
		p.maxResponseBodyBytes = 64
		rec := httptest.NewRecorder()
		out := p.DispatchCandidates(rec, httptest.NewRequest(http.MethodPost, "/", nil), call.Call{Protocol: protocol.ProtocolChat, StartedAt: time.Now()}, []route.Candidate{candidate}, fallbackRequest(t, protocol.ProtocolChat, false))
		if out.Status != call.StatusUpstreamError || rec.Code != http.StatusInternalServerError || rec.Body.Len() != maxErrorBodyBytes {
			t.Fatalf("outcome=%+v code=%d bodyLen=%d", out, rec.Code, rec.Body.Len())
		}
	})
}

func TestPendingBufferLimitUpstreamAttributionAndFailover(t *testing.T) {
	t.Parallel()

	t.Run("same_protocol_keepalive_comments", func(t *testing.T) {
		t.Parallel()
		bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			flusher := w.(http.Flusher)
			for {
				select {
				case <-r.Context().Done():
					return
				default:
				}
				if _, err := io.WriteString(w, ": keep-alive\n\n"); err != nil {
					return
				}
				flusher.Flush()
			}
		}))
		defer bad.Close()
		good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, sseCompleteStream(protocol.ProtocolChat))
		}))
		defer good.Close()

		badCandidate := makeHardeningCandidate("bad", bad.URL, protocol.ProtocolChat)
		goodCandidate := makeHardeningCandidate("good", good.URL, protocol.ProtocolChat)
		p := newHardeningProxy(badCandidate, goodCandidate)
		p.maxPendingBytes = 256
		rec := httptest.NewRecorder()
		out := p.DispatchCandidates(rec, httptest.NewRequest(http.MethodPost, "/", nil),
			call.Call{Protocol: protocol.ProtocolChat, Stream: true, StartedAt: time.Now()},
			[]route.Candidate{badCandidate, goodCandidate}, fallbackRequest(t, protocol.ProtocolChat, true))
		if out.Status != call.StatusSucceeded || len(out.Attempts) != 2 || out.Attempts[0].Status != call.StatusUpstreamError || out.Attempts[0].Status == call.StatusClientWriteError || out.Attempts[0].FirstOutputAt != nil {
			t.Fatalf("failover outcome = %+v", out)
		}
		body := rec.Body.String()
		if rec.Code != http.StatusOK || !strings.Contains(body, "hello") || strings.Contains(body, "keep-alive") {
			t.Fatalf("failover response: code=%d body=%q", rec.Code, body)
		}
	})

	t.Run("cross_protocol_metadata_frames", func(t *testing.T) {
		t.Parallel()
		bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			flusher := w.(http.Flusher)
			frame := "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"r1\",\"status\":\"in_progress\",\"output\":[]}}\n\n"
			for {
				select {
				case <-r.Context().Done():
					return
				default:
				}
				if _, err := io.WriteString(w, frame); err != nil {
					return
				}
				flusher.Flush()
			}
		}))
		defer bad.Close()
		good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, sseCompleteStream(protocol.ProtocolResponses))
		}))
		defer good.Close()

		badCandidate := makeHardeningCandidate("bad-cross", bad.URL, protocol.ProtocolResponses)
		goodCandidate := makeHardeningCandidate("good-cross", good.URL, protocol.ProtocolResponses)
		p := newHardeningProxy(badCandidate, goodCandidate)
		p.maxPendingBytes = 512
		rec := httptest.NewRecorder()
		out := p.DispatchCandidates(rec, httptest.NewRequest(http.MethodPost, "/", nil),
			call.Call{Protocol: protocol.ProtocolChat, Stream: true, StartedAt: time.Now()},
			[]route.Candidate{badCandidate, goodCandidate}, fallbackRequest(t, protocol.ProtocolChat, true))
		if out.Status != call.StatusSucceeded || len(out.Attempts) != 2 || out.Attempts[0].Status != call.StatusUpstreamError || out.Attempts[0].FirstOutputAt != nil {
			t.Fatalf("cross failover outcome = %+v", out)
		}
		body := rec.Body.String()
		if rec.Code != http.StatusOK || !strings.Contains(body, "hello") {
			t.Fatalf("cross failover response: code=%d body=%q", rec.Code, body)
		}
	})
}

func TestStreamClientWriteTimeout(t *testing.T) {
	t.Parallel()

	chatFrame := func(text string) string {
		return "data: {\"choices\":[{\"delta\":{\"content\":\"" + text + "\"}}]}\n\n"
	}
	responsesFrame := func(text string) string {
		return "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"" + text + "\"}\n\n"
	}
	cases := []struct {
		name           string
		entry, target  protocol.Protocol
		initial, flood string
	}{
		{"same_protocol", protocol.ProtocolChat, protocol.ProtocolChat, contentFrame, chatFrame(strings.Repeat("x", 16*1024))},
		{"cross_protocol", protocol.ProtocolChat, protocol.ProtocolResponses, responsesFrame("hello"), responsesFrame(strings.Repeat("x", 16*1024))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var canceledOnce sync.Once
			upstreamCanceled := make(chan struct{})
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer canceledOnce.Do(func() { close(upstreamCanceled) })
				w.Header().Set("Content-Type", "text/event-stream")
				flusher := w.(http.Flusher)
				if _, err := io.WriteString(w, tc.initial); err != nil {
					return
				}
				flusher.Flush()
				// Keep flooding frames so a non-reading client fills the TCP buffers and hits the write deadline.
				for {
					select {
					case <-r.Context().Done():
						return
					default:
					}
					if _, err := io.WriteString(w, tc.flood); err != nil {
						return
					}
					flusher.Flush()
				}
			}))
			defer up.Close()

			candidate := makeHardeningCandidate("slow-upstream", up.URL, tc.target)
			p := newHardeningProxy(candidate)
			p.writeTimeout = 100 * time.Millisecond
			p.idleTimeout = 5 * time.Second
			request := fallbackRequest(t, tc.entry, true)
			results := make(chan call.Outcome, 1)
			gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				results <- p.DispatchCandidates(w, r,
					call.Call{Protocol: tc.entry, Stream: true, StartedAt: time.Now()},
					[]route.Candidate{candidate}, request)
			}))
			defer gateway.Close()

			conn, err := net.Dial("tcp", strings.TrimPrefix(gateway.URL, "http://"))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = conn.Close() }()
			requestText := "POST / HTTP/1.1\r\nHost: " + strings.TrimPrefix(gateway.URL, "http://") + "\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{}"
			if _, err := io.WriteString(conn, requestText); err != nil {
				t.Fatal(err)
			}
			// Deliberately never read from conn.
			select {
			case out := <-results:
				if out.Status != call.StatusClientWriteError || len(out.Attempts) != 1 || out.Attempts[0].Status != call.StatusClientWriteError {
					t.Fatalf("outcome = %+v", out)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("handler did not return after client write timeout")
			}
			select {
			case <-upstreamCanceled:
			case <-time.After(3 * time.Second):
				t.Fatal("upstream request was not canceled after client write timeout")
			}
		})
	}
}

func TestStreamWriteDeadlineClearedForKeepAlive(t *testing.T) {
	t.Parallel()

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseCompleteStream(protocol.ProtocolChat))
	}))
	defer up.Close()

	candidate := makeHardeningCandidate("keepalive-upstream", up.URL, protocol.ProtocolChat)
	p := newHardeningProxy(candidate)
	p.writeTimeout = 80 * time.Millisecond
	request := fallbackRequest(t, protocol.ProtocolChat, true)
	outcomes := make(chan call.Outcome, 2)
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		outcomes <- p.DispatchCandidates(w, r,
			call.Call{Protocol: protocol.ProtocolChat, Stream: true, StartedAt: time.Now()},
			[]route.Candidate{candidate}, request)
	}))
	defer gateway.Close()

	transport := &http.Transport{}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport}
	var reused atomic.Bool
	for i := range 2 {
		if i == 1 {
			time.Sleep(3 * p.writeTimeout)
		}
		req, err := http.NewRequest(http.MethodPost, gateway.URL, strings.NewReader(`{}`))
		if err != nil {
			t.Fatal(err)
		}
		req = req.WithContext(httptrace.WithClientTrace(req.Context(), &httptrace.ClientTrace{
			GotConn: func(info httptrace.GotConnInfo) {
				if info.Reused {
					reused.Store(true)
				}
			},
		}))
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			t.Fatalf("request %d read: %v", i, readErr)
		}
		out := <-outcomes
		if out.Status != call.StatusSucceeded || resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "hello") {
			t.Fatalf("request %d: outcome=%+v status=%d body=%q", i, out, resp.StatusCode, body)
		}
	}
	if !reused.Load() {
		t.Fatal("second request did not reuse keep-alive connection")
	}
}
