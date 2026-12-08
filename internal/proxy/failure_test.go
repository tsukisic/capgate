package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/protocol/chat"
	"github.com/tsukisic/capgate/internal/protocol/ir"
	"github.com/tsukisic/capgate/internal/protocol/responses"
	"github.com/tsukisic/capgate/internal/protocol/sse"
	"github.com/tsukisic/capgate/internal/route"
)

func TestStreamFailureDelivery(t *testing.T) {
	t.Setenv("TEST_FALLBACK_KEY", "fixture")
	for _, entry := range []protocol.Protocol{protocol.ProtocolChat, protocol.ProtocolResponses} {
		for _, upstream := range []protocol.Protocol{protocol.ProtocolChat, protocol.ProtocolResponses} {
			for _, fault := range []string{"eof", "idle", "error", "deadline", "shutdown", "client", "line", "frame"} {
				t.Run(fmt.Sprintf("%s/%s/%s", entry, upstream, fault), func(t *testing.T) {
					path := "../protocol/responses/testdata/text.sse"
					if upstream == protocol.ProtocolChat {
						path = "../protocol/chat/testdata/chat/text.sse"
					}
					data, err := os.ReadFile(path)
					if err != nil {
						t.Fatal(err)
					}
					marker := `"delta":`
					if upstream == protocol.ProtocolChat {
						marker = `"content":`
					}
					pos := bytes.Index(data, []byte(marker))
					end := bytes.Index(data[pos:], []byte("\n\n")) + pos + 2
					prefix := data[:end]
					ctx, cancel := context.WithCancelCause(t.Context())
					defer cancel(nil)
					if fault == "deadline" {
						var stop context.CancelFunc
						ctx, stop = context.WithTimeout(ctx, 100*time.Millisecond)
						defer stop()
					}
					up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						_, _ = w.Write(prefix)
						w.(http.Flusher).Flush()
						switch fault {
						case "error":
							tail := "data: {\"error\":{\"message\":\"fixture failure\"}}\n\n"
							if upstream == protocol.ProtocolResponses {
								tail = "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"error\":{\"message\":\"fixture failure\"}}}\n\n"
							}
							_, _ = w.Write([]byte(tail))
						case "line":
							_, _ = w.Write([]byte("data: " + strings.Repeat("x", sse.MaxLineBytes+1)))
						case "frame":
							for range 20 {
								if _, err := w.Write([]byte("data: " + strings.Repeat("x", sse.MaxLineBytes/2) + "\n")); err != nil {
									return
								}
							}
						case "idle":
							<-r.Context().Done()
						case "deadline", "shutdown", "client":
							if fault != "deadline" {
								time.AfterFunc(30*time.Millisecond, func() {
									if fault == "shutdown" {
										cancel(call.ErrShutdown)
									} else {
										cancel(context.Canceled)
									}
								})
							}
							<-r.Context().Done()
						}
					}))
					defer up.Close()
					w := httptest.NewRecorder()
					c := call.Call{Protocol: entry, Stream: true, ID: "failure", StartedAt: time.Now()}
					candidate := fallbackCandidate(up.URL, upstream)
					p := newTestProxy()
					p.idleTimeout = 50 * time.Millisecond
					if fault == "deadline" || fault == "line" || fault == "frame" {
						// Long enough that reading a multi-megabyte line under -race cannot look idle.
						p.idleTimeout = 5 * time.Second
					}
					out := p.DispatchCandidates(w, httptest.NewRequest("POST", "/", nil).WithContext(ctx), c, []route.Candidate{candidate, candidate}, fallbackRequest(t, entry, true))
					if len(out.Attempts) != 1 {
						t.Fatalf("retried %+v", out)
					}
					if fault == "client" {
						if strings.Contains(w.Body.String(), "gateway_error") || out.Status != call.StatusClientCanceled {
							t.Fatalf("%+v %s", out, w.Body)
						}
						return
					}
					if out.RequestStatus() != call.RequestBrokenAfterOutput || out.Usage != nil {
						t.Fatalf("accounting %+v", out)
					}
					if fault == "error" && !strings.Contains(out.ErrorMessage, "fixture failure") {
						t.Fatalf("missing upstream message in outcome: %+v", out)
					}
					body := w.Body.String()
					if fault == "shutdown" && !strings.Contains(body, `"code":"gateway_shutdown"`) {
						t.Fatal("missing shutdown error code")
					}

					if fault == "error" && entry == upstream {
						// Same-protocol upstream error frame was already delivered verbatim;
						// gateway must not append a duplicate second terminal error frame.
						if strings.Contains(body, `"type":"gateway_error"`) {
							t.Fatalf("duplicate gateway_error appended after upstream error frame: %s", body)
						}
						if entry == protocol.ProtocolChat && strings.Contains(body, "[DONE]") {
							t.Fatal(body)
						}
						if entry == protocol.ProtocolResponses && strings.Count(body, `"type":"response.failed"`) != 1 {
							t.Fatalf("expected exactly 1 response.failed frame, got: %s", body)
						}
					} else {
						if entry == protocol.ProtocolChat && (strings.Contains(body, "[DONE]") || !strings.Contains(body, `"type":"gateway_error"`)) {
							t.Fatal(body)
						}
						if entry == protocol.ProtocolResponses && !strings.Contains(body, `"status":"failed"`) {
							t.Fatal(body)
						}
					}
					if fault == "frame" && entry == upstream {
						return
					}

					if entry == protocol.ProtocolResponses {
						frames := sse.NewReaderFromLines(sse.NewLineReader(strings.NewReader(body), func() {}))
						previous := -1
						responseID := ""
						for {
							frame, err := frames.Next()
							if err != nil {
								break
							}
							var ev struct {
								Type     string `json:"type"`
								Sequence *int   `json:"sequence_number"`
								Response struct {
									ID string `json:"id"`
								} `json:"response"`
							}
							if json.Unmarshal(frame.Data, &ev) != nil {
								continue
							}
							if ev.Type == "response.failed" && strings.Contains(string(frame.Data), "gateway_error") {
								if ev.Sequence == nil || *ev.Sequence != previous+1 {
									t.Fatalf("failure sequence: previous=%d event=%s", previous, frame.Data)
								}
								if responseID != "" && ev.Response.ID != responseID {
									t.Fatal("response identity changed")
								}
							}
							if ev.Sequence != nil {
								previous = *ev.Sequence
							}
							if ev.Response.ID != "" {
								responseID = ev.Response.ID
							}
						}
					}
					found := false
					consume := func(ev ir.Event) error {
						if ev.Kind == ir.EventError {
							found = true
						}
						return nil
					}
					var reader eventReader = chat.EventReader{}
					if entry == protocol.ProtocolResponses {
						reader = responses.EventReader{}
					}
					_ = reader.Read(sse.NewLineReader(strings.NewReader(body), func() {}), consume)
					if !found {
						t.Fatalf("client decoder missed failure; bytes=%d", len(body))
					}
				})
			}
		}
	}
}

func TestFailuresBeforeOutputFallback(t *testing.T) {
	t.Setenv("TEST_FALLBACK_KEY", "fixture")
	for _, entry := range []protocol.Protocol{protocol.ProtocolChat, protocol.ProtocolResponses} {
		for _, upstream := range []protocol.Protocol{protocol.ProtocolChat, protocol.ProtocolResponses} {
			for _, fault := range []string{"eof", "idle", "error"} {
				t.Run(fmt.Sprintf("%s/%s/%s", entry, upstream, fault), func(t *testing.T) {
					path := "../protocol/responses/testdata/text.sse"
					if upstream == protocol.ProtocolChat {
						path = "../protocol/chat/testdata/chat/text.sse"
					}
					good, err := os.ReadFile(path)
					if err != nil {
						t.Fatal(err)
					}
					hits := 0
					up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						hits++
						if hits == 2 {
							_, _ = w.Write(good)
							return
						}
						switch fault {
						case "idle":
							w.WriteHeader(200)
							w.(http.Flusher).Flush()
							<-r.Context().Done()
						case "error":
							if upstream == protocol.ProtocolChat {
								_, _ = fmt.Fprint(w, "data: {\"error\":{\"message\":\"before output\"}}\n\n")
							} else {
								_, _ = fmt.Fprint(w, "data: {\"type\":\"error\",\"message\":\"before output\"}\n\n")
							}
						}
					}))
					defer up.Close()
					p := newTestProxy()
					p.idleTimeout = 30 * time.Millisecond
					w := httptest.NewRecorder()
					candidate := fallbackCandidate(up.URL, upstream)
					out := p.DispatchCandidates(w, httptest.NewRequest("POST", "/", nil), call.Call{Protocol: entry, Stream: true}, []route.Candidate{candidate, candidate}, fallbackRequest(t, entry, true))
					if hits != 2 || out.Status != call.StatusSucceeded || strings.Contains(w.Body.String(), "gateway_error") || strings.Contains(w.Body.String(), "response.failed") {
						t.Fatalf("hits=%d outcome=%+v", hits, out)
					}
				})
			}
		}
	}
}

func TestFailureSequenceCountsUnfinishedFrame(t *testing.T) {
	t.Setenv("TEST_FALLBACK_KEY", "fixture")
	data, err := os.ReadFile("../protocol/responses/testdata/text.sse")
	if err != nil {
		t.Fatal(err)
	}
	pos := bytes.Index(data, []byte(`"delta":`))
	end := bytes.Index(data[pos:], []byte("\n\n")) + pos + 2
	next := bytes.Index(data[end:], []byte("\n\n")) + end
	// The upstream sends one more complete event line, then disconnects before its blank delimiter.
	body := append(append([]byte{}, data[:next]...), '\n')
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write(body) }))
	defer up.Close()
	writer := httptest.NewRecorder()
	candidate := fallbackCandidate(up.URL, protocol.ProtocolResponses)
	out := newTestProxy().DispatchCandidates(writer, httptest.NewRequest("POST", "/", nil), call.Call{Protocol: protocol.ProtocolResponses, Stream: true}, []route.Candidate{candidate}, fallbackRequest(t, protocol.ProtocolResponses, true))
	if out.Status != call.StatusBrokenStream {
		t.Fatalf("status %s", out.Status)
	}
	frames := sse.NewReader(strings.NewReader(writer.Body.String()))
	seen := map[int]bool{}
	var lastType string
	for {
		frame, err := frames.Next()
		if err != nil {
			break
		}
		var event struct {
			Type     string `json:"type"`
			Sequence *int   `json:"sequence_number"`
		}
		if json.Unmarshal(frame.Data, &event) != nil || event.Sequence == nil {
			continue
		}
		if seen[*event.Sequence] {
			t.Fatalf("duplicate sequence_number %d in %s", *event.Sequence, writer.Body.String())
		}
		seen[*event.Sequence] = true
		lastType = event.Type
	}
	if lastType != "response.failed" {
		t.Fatalf("last event %q", lastType)
	}
}
