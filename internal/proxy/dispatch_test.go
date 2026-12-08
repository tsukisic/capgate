package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/protocol/chat"
	"github.com/tsukisic/capgate/internal/protocol/responses"
	"github.com/tsukisic/capgate/internal/route"
)

func TestDispatchCanceledBeforeFirstAttempt(t *testing.T) {
	for _, entry := range []protocol.Protocol{protocol.ProtocolChat, protocol.ProtocolResponses} {
		for _, tc := range []struct {
			name       string
			cause      error
			status     call.Status
			httpStatus int
			code       string
		}{
			{"client", context.Canceled, call.StatusClientCanceled, 0, ""},
			{"deadline", context.DeadlineExceeded, call.StatusRequestTimeout, http.StatusGatewayTimeout, "upstream_timeout"},
			{"shutdown", call.ErrShutdown, call.StatusGatewayShutdown, http.StatusServiceUnavailable, "gateway_shutdown"},
		} {
			t.Run(string(entry)+"/"+tc.name, func(t *testing.T) {
				started := time.Now()
				var ctx context.Context
				if errors.Is(tc.cause, context.DeadlineExceeded) {
					deadlineCtx, stop := context.WithDeadline(t.Context(), started.Add(-time.Second))
					defer stop()
					ctx = deadlineCtx
				} else {
					canceledCtx, cancel := context.WithCancelCause(t.Context())
					cancel(tc.cause)
					ctx = canceledCtx
				}
				w := httptest.NewRecorder()
				w.Code = 0
				c := call.Call{Protocol: entry, Stream: true, StartedAt: started}
				request := fallbackRequest(t, entry, true)
				candidates := []route.Candidate{{Upstream: config.Upstream{Protocol: entry}, Model: "fixture"}}
				out := newTestProxy().DispatchCandidates(w, httptest.NewRequest(http.MethodPost, "/", nil).WithContext(ctx), c, candidates, request)
				if out.Status != tc.status || len(out.Attempts) != 0 || out.EndedAt.Before(started) || out.EndedAt.After(time.Now()) {
					t.Fatalf("outcome: %+v", out)
				}
				if w.Code != tc.httpStatus {
					t.Fatalf("HTTP status = %d, want %d, body = %q", w.Code, tc.httpStatus, w.Body)
				}
				if tc.httpStatus == 0 {
					if w.Body.Len() != 0 || len(w.Header()) != 0 {
						t.Fatalf("response written after client cancellation: %v %q", w.Header(), w.Body)
					}
					return
				}
				var body struct {
					Error struct{ Code, Type, Message string }
				}
				if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
					t.Fatal(err)
				}
				if w.Header().Get("Content-Type") != "application/json" || body.Error.Code != tc.code || body.Error.Type != "gateway_error" || body.Error.Message == "" {
					t.Fatalf("error response: %v %q", w.Header(), w.Body)
				}
			})
		}
	}
}

func TestCandidateBodies(t *testing.T) {
	for _, entry := range []protocol.Protocol{protocol.ProtocolChat, protocol.ProtocolResponses} {
		t.Run(string(entry), func(t *testing.T) {
			raw := []byte(`{"model":"cap","messages":[{"role":"user","content":"hello"}],"stream":true,"seed":42,"stream_options":{"extra":true}}`)
			request := Request{Protocol: entry}
			var err error
			if entry == protocol.ProtocolChat {
				request.IR, err = chat.Parse(raw)
			} else {
				raw = []byte(`{"model":"cap","input":"hello","store":true,"stream":true,"metadata":{"tag":"keep"}}`)
				parsed, e := responses.Parse(raw)
				err = e
				request.IR = parsed.IR
			}
			if err != nil {
				t.Fatal(err)
			}
			request.Raw = raw
			original := bytes.Clone(raw)
			for _, out := range []protocol.Protocol{protocol.ProtocolChat, protocol.ProtocolResponses, entry} {
				candidate := route.Candidate{Model: "candidate-" + string(out), Upstream: config.Upstream{Protocol: out}}
				body, _, err := request.bodyFor(candidate)
				if err != nil {
					t.Fatal(err)
				}
				var fields map[string]json.RawMessage
				if err := json.Unmarshal(body, &fields); err != nil {
					t.Fatal(err)
				}
				if string(fields["model"]) != `"`+candidate.Model+`"` {
					t.Fatalf("%s", body)
				}
				if out == entry {
					if entry == protocol.ProtocolResponses {
						if string(fields["store"]) != "false" || fields["metadata"] == nil {
							t.Fatalf("%s", body)
						}
					} else {
						var options map[string]bool
						_ = json.Unmarshal(fields["stream_options"], &options)
						if !options["include_usage"] || !options["extra"] || fields["seed"] == nil {
							t.Fatalf("%s", body)
						}
					}
				}
			}
			if !bytes.Equal(request.Raw, original) || request.IR.Model != "cap" {
				t.Fatal("candidate changed entrance request")
			}
		})
	}
}
