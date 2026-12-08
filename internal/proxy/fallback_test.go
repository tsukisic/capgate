package proxy

import (
	"context"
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
	"github.com/tsukisic/capgate/internal/protocol/chat"
	"github.com/tsukisic/capgate/internal/protocol/ir"
	"github.com/tsukisic/capgate/internal/protocol/responses"
	"github.com/tsukisic/capgate/internal/route"
)

func fallbackRequest(t *testing.T, entry protocol.Protocol, stream bool) Request {
	t.Helper()
	req := Request{Protocol: entry}
	var err error
	if entry == protocol.ProtocolChat {
		req.Raw = []byte(fmt.Sprintf(`{"model":"cap","messages":[{"role":"user","content":"hello"}],"stream":%t}`, stream))
		req.IR, err = chat.Parse(req.Raw)
	} else {
		req.Raw = []byte(fmt.Sprintf(`{"model":"cap","input":"hello","stream":%t}`, stream))
		parsed, parseErr := responses.Parse(req.Raw)
		err = parseErr
		req.IR = parsed.IR
	}
	if err != nil {
		t.Fatal(err)
	}
	return req
}

func fallbackCandidate(url string, proto protocol.Protocol) route.Candidate {
	return route.Candidate{Model: "m", Upstream: config.Upstream{ID: string(proto), BaseURL: url, Protocol: proto, APIKeyEnv: "TEST_FALLBACK_KEY"}}
}

func TestFallbackReplay(t *testing.T) {
	t.Setenv("TEST_FALLBACK_KEY", "fixture")
	for _, entry := range []protocol.Protocol{protocol.ProtocolChat, protocol.ProtocolResponses} {
		for _, target := range []protocol.Protocol{protocol.ProtocolChat, protocol.ProtocolResponses} {
			for _, stream := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/%s/%t", entry, target, stream), func(t *testing.T) {
					path := "../protocol/responses/testdata/text.sse"
					if target == protocol.ProtocolChat {
						path = "../protocol/chat/testdata/chat/text.sse"
					}
					data, err := os.ReadFile(path)
					if err != nil {
						t.Fatal(err)
					}
					good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write(data) }))
					defer good.Close()
					// Cross-protocol always requests a stream. Same-protocol non-stream uses a complete body.
					if !stream && entry == target {
						good.Close()
						body := `{"choices":[{"message":{"content":"hello"},"finish_reason":"stop"}]}`
						if target == protocol.ProtocolResponses {
							body = `{"id":"r","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"hello"}]}]}`
						}
						good = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(body)) }))
						defer good.Close()
					}
					request := fallbackRequest(t, entry, stream)
					invocation := call.Call{ID: "test", Protocol: entry, Stream: stream, StartedAt: time.Unix(1, 0)}
					candidate := fallbackCandidate(good.URL, target)
					baseline := httptest.NewRecorder()
					expected := newTestProxy().DispatchCandidates(baseline, httptest.NewRequest("POST", "/", nil), invocation, []route.Candidate{candidate}, request)
					if expected.Status != call.StatusSucceeded {
						t.Fatalf("baseline %+v", expected)
					}
					for _, fault := range []string{"connect", "headers", "429", "500", "eof", "cross-connect", "cross-headers", "cross-429", "cross-500", "cross-eof"} {
						t.Run(fault, func(t *testing.T) {
							failedProtocol := entry
							if strings.HasPrefix(fault, "cross-") {
								if entry == protocol.ProtocolChat {
									failedProtocol = protocol.ProtocolResponses
								} else {
									failedProtocol = protocol.ProtocolChat
								}
								fault = strings.TrimPrefix(fault, "cross-")
							}

							bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
								switch fault {
								case "headers":
									select {
									case <-r.Context().Done():
									case <-time.After(100 * time.Millisecond):
									}
								case "429":
									w.WriteHeader(429)
								case "500":
									w.WriteHeader(500)
								}
							}))
							defer bad.Close()
							url := bad.URL
							if fault == "connect" {
								bad.Close()
							}
							p := newTestProxy()
							p.client.Transport.(*http.Transport).ResponseHeaderTimeout = 20 * time.Millisecond
							writer := httptest.NewRecorder()
							out := p.DispatchCandidates(writer, httptest.NewRequest("POST", "/", nil), invocation, []route.Candidate{fallbackCandidate(url, failedProtocol), candidate}, request)
							if len(out.Attempts) != 2 || out.Status != call.StatusSucceeded || writer.Body.String() != baseline.Body.String() {
								t.Fatalf("attempts=%+v response=%s baseline=%s", out, writer.Body.String(), baseline.Body.String())
							}
							_, result, _ := out.Attempts[0].Terminal()
							if result != call.AttemptRetryableError {
								t.Fatal(result)
							}
						})
					}
				})
			}
		}
	}
}

func TestFallbackStops(t *testing.T) {
	t.Setenv("TEST_FALLBACK_KEY", "fixture")
	for _, status := range []int{400, 500} {
		hits := 0
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits++
			w.WriteHeader(status)
			_, _ = fmt.Fprintf(w, `{"error":{"message":"failure %d"}}`, hits)
		}))
		candidate := fallbackCandidate(up.URL, protocol.ProtocolChat)
		w := httptest.NewRecorder()
		out := newTestProxy().DispatchCandidates(w, httptest.NewRequest("POST", "/", nil), call.Call{Protocol: protocol.ProtocolChat}, []route.Candidate{candidate, candidate, candidate, candidate}, fallbackRequest(t, protocol.ProtocolChat, false))
		up.Close()
		want := 3
		if status == 400 {
			want = 1
		}
		if hits != want || len(out.Attempts) != want || w.Code != status || !strings.Contains(w.Body.String(), fmt.Sprintf("failure %d", want)) || out.RequestStatus() != call.RequestUpstreamFailed {
			t.Fatalf("hits=%d out=%+v body=%s", hits, out, w.Body.String())
		}
	}
}

func TestFallbackPendingAndCancel(t *testing.T) {
	t.Setenv("TEST_FALLBACK_KEY", "fixture")
	started := make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n")
		w.(http.Flusher).Flush()
		close(started)
		select {
		case <-r.Context().Done():
		case <-time.After(100 * time.Millisecond):
		}
	}))
	defer up.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	w := httptest.NewRecorder()
	candidate := fallbackCandidate(up.URL, protocol.ProtocolChat)
	done := make(chan call.Outcome, 1)
	go func() {
		done <- newTestProxy().DispatchCandidates(w, httptest.NewRequest("POST", "/", nil).WithContext(ctx), call.Call{Protocol: protocol.ProtocolChat, Stream: true}, []route.Candidate{candidate, candidate}, fallbackRequest(t, protocol.ProtocolChat, true))
	}()
	<-started
	cancel()
	out := <-done
	if len(out.Attempts) != 1 || out.Status != call.StatusClientCanceled || w.Body.Len() != 0 || w.Flushed {
		t.Fatalf("%+v body=%s", out, w.Body.String())
	}
}

type observedWriter struct {
	*httptest.ResponseRecorder
	writes chan struct{}
}

func (w observedWriter) WriteHeader(status int) {
	select {
	case w.writes <- struct{}{}:
	default:
	}
	w.ResponseRecorder.WriteHeader(status)
}

func (w observedWriter) Write(data []byte) (int, error) {
	select {
	case w.writes <- struct{}{}:
	default:
	}
	return w.ResponseRecorder.Write(data)
}

func TestNoClientWritesBeforeContent(t *testing.T) {
	t.Setenv("TEST_FALLBACK_KEY", "fixture")
	for _, entry := range []protocol.Protocol{protocol.ProtocolChat, protocol.ProtocolResponses} {
		t.Run(string(entry), func(t *testing.T) {
			pending := make(chan struct{})
			release := make(chan struct{})
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n")
				w.(http.Flusher).Flush()
				close(pending)
				<-release
				_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\ndata: [DONE]\n\n")
			}))
			defer up.Close()
			w := observedWriter{httptest.NewRecorder(), make(chan struct{}, 1)}
			done := make(chan call.Outcome, 1)
			request := fallbackRequest(t, entry, true)
			go func() {
				done <- newTestProxy().DispatchCandidates(w, httptest.NewRequest("POST", "/", nil), call.Call{Protocol: entry, Stream: true}, []route.Candidate{fallbackCandidate(up.URL, protocol.ProtocolChat)}, request)
			}()
			<-pending
			select {
			case <-w.writes:
				close(release)
				<-done
				t.Fatal("client received headers or body before content")
			case <-time.After(30 * time.Millisecond):
			}
			close(release)
			out := <-done
			if out.Status != call.StatusSucceeded || !strings.Contains(w.Body.String(), "hello") {
				t.Fatalf("%+v %s", out, w.Body.String())
			}
		})
	}
}

func TestNonStreamObservationFailurePassesThrough(t *testing.T) {
	t.Setenv("TEST_FALLBACK_KEY", "fixture")
	// choices has a legal JSON value with a shape unknown to the observer.
	body := `{"choices":"provider-extension","opaque":true}`
	var observer chat.Observer
	if err := observer.DecodeResponse([]byte(body), func(ir.Event) {}); err == nil {
		t.Fatal("fixture must exercise an observation decode failure")
	}
	hits := 0
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits++; _, _ = fmt.Fprint(w, body) }))
	defer up.Close()
	candidate := fallbackCandidate(up.URL, protocol.ProtocolChat)
	writer := httptest.NewRecorder()
	out := newTestProxy().DispatchCandidates(writer, httptest.NewRequest("POST", "/", nil), call.Call{Protocol: protocol.ProtocolChat}, []route.Candidate{candidate, candidate}, fallbackRequest(t, protocol.ProtocolChat, false))
	if out.Status != call.StatusSucceeded || len(out.Attempts) != 1 || hits != 1 || writer.Code != 200 || writer.Body.String() != body {
		t.Fatalf("%+v hits=%d body=%s", out, hits, writer.Body.String())
	}
	_, result, _ := out.Attempts[0].Terminal()
	if result != call.AttemptOK {
		t.Fatal(result)
	}
}

func TestFinalTransportErrorReplacesPrivateOutput(t *testing.T) {
	t.Setenv("TEST_FALLBACK_KEY", "fixture")
	for _, entry := range []protocol.Protocol{protocol.ProtocolChat, protocol.ProtocolResponses} {
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n")
		}))
		candidate := fallbackCandidate(up.URL, protocol.ProtocolChat)
		writer := httptest.NewRecorder()
		out := newTestProxy().DispatchCandidates(writer, httptest.NewRequest("POST", "/", nil), call.Call{Protocol: entry, Stream: true}, []route.Candidate{candidate, candidate}, fallbackRequest(t, entry, true))
		up.Close()
		if len(out.Attempts) != 2 || writer.Code != 502 || strings.Contains(writer.Body.String(), "data:") || !strings.Contains(writer.Body.String(), `"message":"broken_stream"`) {
			t.Fatalf("%+v %d %s", out, writer.Code, writer.Body.String())
		}
	}
}

func TestCrossUpstreamRejectionKeepsStatus(t *testing.T) {
	t.Setenv("TEST_FALLBACK_KEY", "fixture")
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = fmt.Fprint(w, `{"error":{"message":"temperature out of range"}}`)
	}))
	defer up.Close()
	writer := httptest.NewRecorder()
	candidate := fallbackCandidate(up.URL, protocol.ProtocolChat)
	out := newTestProxy().DispatchCandidates(writer, httptest.NewRequest("POST", "/", nil), call.Call{Protocol: protocol.ProtocolResponses, Stream: true}, []route.Candidate{candidate, candidate}, fallbackRequest(t, protocol.ProtocolResponses, true))
	if len(out.Attempts) != 1 || writer.Code != http.StatusBadRequest || !strings.Contains(writer.Body.String(), `"message":"temperature out of range"`) {
		t.Fatalf("%+v %d %s", out, writer.Code, writer.Body.String())
	}
}

func TestDeadlineBeforeContentDeliversError(t *testing.T) {
	t.Setenv("TEST_FALLBACK_KEY", "fixture")
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Reading the body lets the server notice the client closing the connection.
		_, _ = io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
	}))
	defer up.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	writer := httptest.NewRecorder()
	candidate := fallbackCandidate(up.URL, protocol.ProtocolChat)
	out := newTestProxy().DispatchCandidates(writer, httptest.NewRequest("POST", "/", nil).WithContext(ctx), call.Call{Protocol: protocol.ProtocolChat, Stream: true}, []route.Candidate{candidate, candidate}, fallbackRequest(t, protocol.ProtocolChat, true))
	if out.Status != call.StatusRequestTimeout || len(out.Attempts) != 1 || writer.Code != http.StatusGatewayTimeout || !strings.Contains(writer.Body.String(), "request_timeout") {
		t.Fatalf("%+v %d %s", out, writer.Code, writer.Body.String())
	}
}

// flushRecorder remembers what the client had received at each flush.
type flushRecorder struct {
	*httptest.ResponseRecorder
	flushed chan string
}

func (w *flushRecorder) Flush() {
	w.ResponseRecorder.Flush()
	select {
	case w.flushed <- w.Body.String():
	default:
	}
}

func TestFirstCommittedContentIsFlushed(t *testing.T) {
	t.Setenv("TEST_FALLBACK_KEY", "fixture")
	release := make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"first\"}}]}\n\n")
		w.(http.Flusher).Flush()
		<-release
		_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
	}))
	defer up.Close()
	defer close(release)
	writer := &flushRecorder{ResponseRecorder: httptest.NewRecorder(), flushed: make(chan string, 16)}
	go newTestProxy().DispatchCandidates(writer, httptest.NewRequest("POST", "/", nil), call.Call{Protocol: protocol.ProtocolResponses, Stream: true}, []route.Candidate{fallbackCandidate(up.URL, protocol.ProtocolChat)}, fallbackRequest(t, protocol.ProtocolResponses, true))
	deadline := time.After(3 * time.Second)
	for {
		select {
		case body := <-writer.flushed:
			if strings.Contains(body, `"delta":"first"`) {
				return
			}
		case <-deadline:
			t.Fatal("first content was not flushed while the upstream paused")
		}
	}
}

func TestFallbackBeforeResponsesDelivery(t *testing.T) {
	t.Setenv("TEST_FALLBACK_KEY", "fixture")
	for _, tc := range []struct {
		name   string
		stream bool
		delta  string
	}{
		{"collected text", false, "private"},
		{"empty stream delta", true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = fmt.Fprintf(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":%q}\n\n", tc.delta)
			}))
			defer bad.Close()
			good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"healthy\"}\n\ndata: {\"type\":\"response.completed\"}\n\n")
			}))
			defer good.Close()
			writer := httptest.NewRecorder()
			entry := call.Call{Protocol: protocol.ProtocolChat, Stream: tc.stream}
			candidates := []route.Candidate{fallbackCandidate(bad.URL, protocol.ProtocolResponses), fallbackCandidate(good.URL, protocol.ProtocolResponses)}
			out := newTestProxy().DispatchCandidates(writer, httptest.NewRequest("POST", "/", nil), entry, candidates, fallbackRequest(t, entry.Protocol, tc.stream))
			if len(out.Attempts) != 2 || out.RequestStatus() != call.RequestOK || out.FirstOutputAt == nil {
				t.Fatalf("outcome: %+v", out)
			}
			if !out.Attempts[0].Retryable() || writer.Code != http.StatusOK || !strings.Contains(writer.Body.String(), "healthy") || strings.Contains(writer.Body.String(), "private") {
				t.Fatalf("attempts=%+v body=%s", out.Attempts, writer.Body.String())
			}
		})
	}
}
