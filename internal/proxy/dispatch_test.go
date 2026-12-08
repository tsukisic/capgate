package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/pricing"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/protocol/chat"
	"github.com/tsukisic/capgate/internal/protocol/responses"
	"github.com/tsukisic/capgate/internal/route"
	"github.com/tsukisic/capgate/internal/upstreamslots"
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

func TestDispatchReroutedSemantics(t *testing.T) {
	t.Setenv("TEST_FALLBACK_KEY", "fixture")

	chatOK := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":4,"total_tokens":14}}`)
	}))
	defer chatOK.Close()

	chat500 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, `{"error":{"message":"boom"}}`)
	}))
	defer chat500.Close()

	chat400 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"error":{"message":"bad request"}}`)
	}))
	defer chat400.Close()

	chatBrokenAfterOutput := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n")
	}))
	defer chatBrokenAfterOutput.Close()

	embedOK := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"data":[{"embedding":[0.1]}],"usage":{"prompt_tokens":3}}`)
	}))
	defer embedOK.Close()

	rerankOK := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"results":[{"index":0,"relevance_score":0.9}],"usage":{"prompt_tokens":4,"total_tokens":4}}`)
	}))
	defer rerankOK.Close()

	cand := func(id, url string, proto protocol.Protocol) route.Candidate {
		return route.Candidate{
			Model: "m-" + id,
			Upstream: config.Upstream{
				ID:             id,
				BaseURL:        url,
				Protocol:       proto,
				APIKeyEnv:      "TEST_FALLBACK_KEY",
				MaxConcurrency: 1,
			},
		}
	}

	proxyFor := func(cands ...route.Candidate) *Proxy {
		ups := make([]config.Upstream, len(cands))
		for i, c := range cands {
			ups[i] = c.Upstream
		}
		return New(upstreamslots.New(ups))
	}

	t.Run("planned index 0 delivered is not rerouted", func(t *testing.T) {
		cands := []route.Candidate{cand("u1", chatOK.URL, protocol.ProtocolChat), cand("u2", chatOK.URL, protocol.ProtocolChat)}
		out := proxyFor(cands...).DispatchCandidates(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", nil), call.Call{Protocol: protocol.ProtocolChat}, cands, fallbackRequest(t, protocol.ProtocolChat, false))
		if out.Status != call.StatusSucceeded || out.Rerouted {
			t.Fatalf("planned index 0 delivered: status=%s rerouted=%t, want succeeded + false", out.Status, out.Rerouted)
		}
	})

	t.Run("slot-full skip to candidate 1 is rerouted even with single attempt", func(t *testing.T) {
		c0 := cand("u-busy", chatOK.URL, protocol.ProtocolChat)
		c1 := cand("u-free", chatOK.URL, protocol.ProtocolChat)
		slots := upstreamslots.New([]config.Upstream{c0.Upstream, c1.Upstream})
		release, ok := slots.TryAcquire("u-busy")
		if !ok {
			t.Fatal("failed to pre-occupy u-busy slot")
		}
		defer release()

		out := New(slots).DispatchCandidates(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", nil), call.Call{Protocol: protocol.ProtocolChat}, []route.Candidate{c0, c1}, fallbackRequest(t, protocol.ProtocolChat, false))
		if out.Status != call.StatusSucceeded || len(out.Attempts) != 1 || out.Attempts[0].Upstream != "u-free" || !out.Rerouted {
			t.Fatalf("slot-full skip: status=%s attempts=%+v rerouted=%t, want succeeded + 1 attempt on u-free + rerouted=true", out.Status, out.Attempts, out.Rerouted)
		}
	})

	t.Run("pre-commit failover to candidate 1 is rerouted across chat, embedding, and rerank", func(t *testing.T) {
		// Chat failover.
		chatCands := []route.Candidate{cand("u-bad", chat500.URL, protocol.ProtocolChat), cand("u-ok", chatOK.URL, protocol.ProtocolChat)}
		outChat := proxyFor(chatCands...).DispatchCandidates(
			httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", nil),
			call.Call{Protocol: protocol.ProtocolChat},
			chatCands,
			fallbackRequest(t, protocol.ProtocolChat, false),
		)
		if outChat.Status != call.StatusSucceeded || len(outChat.Attempts) != 2 || !outChat.Rerouted {
			t.Fatalf("chat failover: %+v", outChat)
		}

		// Embedding failover.
		embedCands := []route.Candidate{cand("e-bad", chat500.URL, protocol.ProtocolEmbedding), cand("e-ok", embedOK.URL, protocol.ProtocolEmbedding)}
		outEmbed := proxyFor(embedCands...).DispatchCandidates(
			httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", nil),
			call.Call{Protocol: protocol.ProtocolEmbedding},
			embedCands,
			Request{Protocol: protocol.ProtocolEmbedding, Raw: []byte(`{"model":"embed","input":"hi"}`)},
		)
		if outEmbed.Status != call.StatusSucceeded || len(outEmbed.Attempts) != 2 || !outEmbed.Rerouted {
			t.Fatalf("embedding failover: %+v", outEmbed)
		}

		// Rerank failover.
		rerankCands := []route.Candidate{cand("r-bad", chat500.URL, protocol.ProtocolRerank), cand("r-ok", rerankOK.URL, protocol.ProtocolRerank)}
		outRerank := proxyFor(rerankCands...).DispatchCandidates(
			httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", nil),
			call.Call{Protocol: protocol.ProtocolRerank},
			rerankCands,
			Request{
				Protocol: protocol.ProtocolRerank,
				Raw:      []byte(`{"model":"rerank","query":"q","documents":["d"]}`),
				Rerank:   RerankLimits{Documents: 1, MaxResults: 1},
			},
		)
		if outRerank.Status != call.StatusSucceeded || len(outRerank.Attempts) != 2 || !outRerank.Rerouted {
			t.Fatalf("rerank failover: %+v", outRerank)
		}
	})

	t.Run("all candidates failing including same-protocol error body commit is not rerouted", func(t *testing.T) {
		w := httptest.NewRecorder()
		failCands := []route.Candidate{cand("u1", chat500.URL, protocol.ProtocolChat), cand("u2", chat500.URL, protocol.ProtocolChat)}
		out := proxyFor(failCands...).DispatchCandidates(
			w, httptest.NewRequest(http.MethodPost, "/", nil),
			call.Call{Protocol: protocol.ProtocolChat},
			failCands,
			fallbackRequest(t, protocol.ProtocolChat, false),
		)
		if out.RequestStatus() != call.RequestUpstreamFailed || out.Rerouted {
			t.Fatalf("both 500 should not be rerouted: status=%s rerouted=%t", out.RequestStatus(), out.Rerouted)
		}

		// Slot-full skip to candidate 1 that returns 400.
		c0 := cand("u-busy", chatOK.URL, protocol.ProtocolChat)
		c1 := cand("u-400", chat400.URL, protocol.ProtocolChat)
		slots := upstreamslots.New([]config.Upstream{c0.Upstream, c1.Upstream})
		release, _ := slots.TryAcquire("u-busy")
		defer release()
		out400 := New(slots).DispatchCandidates(
			httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", nil),
			call.Call{Protocol: protocol.ProtocolChat},
			[]route.Candidate{c0, c1},
			fallbackRequest(t, protocol.ProtocolChat, false),
		)
		if out400.RequestStatus() != call.RequestUpstreamFailed || out400.Rerouted {
			t.Fatalf("slot-full -> 400 should not be rerouted: status=%s rerouted=%t", out400.RequestStatus(), out400.Rerouted)
		}
	})

	t.Run("candidate 1 delivering partial stream before breaking is rerouted", func(t *testing.T) {
		streamCands := []route.Candidate{cand("u1", chat500.URL, protocol.ProtocolChat), cand("u2", chatBrokenAfterOutput.URL, protocol.ProtocolChat)}
		out := proxyFor(streamCands...).DispatchCandidates(
			httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", nil),
			call.Call{Protocol: protocol.ProtocolChat, Stream: true},
			streamCands,
			fallbackRequest(t, protocol.ProtocolChat, true),
		)
		if out.RequestStatus() != call.RequestBrokenAfterOutput || !out.Rerouted {
			t.Fatalf("candidate 1 broken_after_output: status=%s rerouted=%t, want broken_after_output + true", out.RequestStatus(), out.Rerouted)
		}
	})

	t.Run("cross-protocol non-streaming cancel before commit clears delivery, rerouted, usage, and cost", func(t *testing.T) {
		respSSE := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hi\"}\n\n")
			_, _ = io.WriteString(w, "data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":10,\"output_tokens\":4,\"total_tokens\":14}}}\n\n")
		}))
		defer respSSE.Close()

		crossCands := []route.Candidate{
			cand("u1", chat500.URL, protocol.ProtocolChat),
			cand("u2", respSSE.URL, protocol.ProtocolResponses),
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		p := proxyFor(crossCands...).WithAttemptObserver(func(_ context.Context, _ string, a call.Attempt) {
			if a.Upstream == "u2" {
				// Client disconnects after candidate 1 finishes buffering but before finishDelivery commits.
				cancel()
			}
		})
		rec := httptest.NewRecorder()
		out := p.DispatchCandidates(
			rec, httptest.NewRequest(http.MethodPost, "/", nil).WithContext(ctx),
			call.Call{Protocol: protocol.ProtocolChat, Stream: false},
			crossCands,
			fallbackRequest(t, protocol.ProtocolChat, false),
		)
		if rec.Body.Len() != 0 {
			t.Fatalf("expected uncommitted response body, got %q", rec.Body.String())
		}
		if out.Status != call.StatusClientCanceled || out.RequestStatus() != call.RequestClientCanceled {
			t.Fatalf("status=%s reqStatus=%s, want client_canceled", out.Status, out.RequestStatus())
		}
		if out.Rerouted || out.Usage != nil || out.FirstOutputAt != nil {
			t.Fatalf("uncommitted canceled response should clear rerouted/usage/first_output: %+v", out)
		}
		snap := pricing.NewSnapshot(pricing.Rates{Currency: "USD", PerCall: 500})
		cost, err := snap.Cost(out)
		if err != nil || cost != nil {
			t.Fatalf("uncommitted canceled response must not be charged: cost=%v err=%v", cost, err)
		}
	})

	t.Run("cross-protocol non-streaming fallback preserves rerouted when final commit write fails", func(t *testing.T) {
		respSSE := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hi\"}\n\n")
			_, _ = io.WriteString(w, "data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":10,\"output_tokens\":4,\"total_tokens\":14}}}\n\n")
		}))
		defer respSSE.Close()

		crossCands := []route.Candidate{
			cand("u1", chat500.URL, protocol.ProtocolChat),
			cand("u2", respSSE.URL, protocol.ProtocolResponses),
		}
		fw := &failingWriteResponseWriter{header: make(http.Header)}
		out := proxyFor(crossCands...).DispatchCandidates(
			fw, httptest.NewRequest(http.MethodPost, "/", nil),
			call.Call{Protocol: protocol.ProtocolChat, Stream: false},
			crossCands,
			fallbackRequest(t, protocol.ProtocolChat, false),
		)
		if out.Status != call.StatusClientWriteError || !out.Rerouted {
			t.Fatalf("final commit write error: status=%s rerouted=%t, want client_write_error + true", out.Status, out.Rerouted)
		}
	})

	t.Run("undelivered failed stream with usage frame drops usage from outcome", func(t *testing.T) {
		usageOnlyBroken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":5,\"total_tokens\":15,\"prompt_tokens_details\":{\"cached_tokens\":4},\"completion_tokens_details\":{\"reasoning_tokens\":2}}}\n\n")
		}))
		defer usageOnlyBroken.Close()

		cands := []route.Candidate{cand("u1", usageOnlyBroken.URL, protocol.ProtocolChat)}
		rec := httptest.NewRecorder()
		out := proxyFor(cands...).DispatchCandidates(
			rec, httptest.NewRequest(http.MethodPost, "/", nil),
			call.Call{Protocol: protocol.ProtocolChat, Stream: true},
			cands,
			fallbackRequest(t, protocol.ProtocolChat, true),
		)
		if out.Status != call.StatusBrokenStream || out.Usage != nil || out.Rerouted {
			t.Fatalf("undelivered failed stream with usage: status=%s usage=%+v rerouted=%t, want broken_stream + nil + false",
				out.Status, out.Usage, out.Rerouted)
		}
	})

	t.Run("duplicate candidate target retry is not counted as rerouted", func(t *testing.T) {
		var calls int
		flaky := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls++
			w.Header().Set("Content-Type", "application/json")
			if calls == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, `{"error":{"message":"transient"}}`)
				return
			}
			_, _ = io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":4,"total_tokens":14}}`)
		}))
		defer flaky.Close()

		dup := cand("u1", flaky.URL, protocol.ProtocolChat)
		dupCands := []route.Candidate{dup, dup}
		out := proxyFor(dup).DispatchCandidates(
			httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", nil),
			call.Call{Protocol: protocol.ProtocolChat},
			dupCands,
			fallbackRequest(t, protocol.ProtocolChat, false),
		)
		if out.Status != call.StatusSucceeded || len(out.Attempts) != 2 || out.Rerouted {
			t.Fatalf("duplicate candidate retry: status=%s attempts=%d rerouted=%t, want succeeded + 2 + false",
				out.Status, len(out.Attempts), out.Rerouted)
		}
	})

	t.Run("cross-protocol non-streaming shutdown before finishAttempt clears attempt FirstOutputAt", func(t *testing.T) {
		respSSE := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hi\"}\n\n")
			_, _ = io.WriteString(w, "data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":10,\"output_tokens\":4,\"total_tokens\":14}}}\n\n")
		}))
		defer respSSE.Close()

		crossCands := []route.Candidate{
			cand("u1", chat500.URL, protocol.ProtocolChat),
			cand("u2", respSSE.URL, protocol.ProtocolResponses),
		}
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)

		p := proxyFor(crossCands...)
		baseTransport := p.client.Transport
		if baseTransport == nil {
			baseTransport = http.DefaultTransport
		}
		p.client = &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				resp, err := baseTransport.RoundTrip(req)
				if err != nil {
					return nil, err
				}
				if resp.StatusCode == http.StatusOK {
					// Cancel with ErrShutdown inside resp.Body.Close(), which runs after
					// cross.go sets a.FirstOutputAt on the uncommitted buffer and before
					// attemptUpstream's deferred finishAttempt classifies the attempt.
					resp.Body = &onCloseReadCloser{
						ReadCloser: resp.Body,
						onClose:    func() { cancel(call.ErrShutdown) },
					}
				}
				return resp, nil
			}),
		}

		rec := httptest.NewRecorder()
		out := p.DispatchCandidates(
			rec, httptest.NewRequest(http.MethodPost, "/", nil).WithContext(ctx),
			call.Call{Protocol: protocol.ProtocolChat, Stream: false},
			crossCands,
			fallbackRequest(t, protocol.ProtocolChat, false),
		)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status code = %d, want 503; body=%s", rec.Code, rec.Body.String())
		}
		if out.RequestStatus() == call.RequestBrokenAfterOutput {
			t.Fatalf("uncommitted shutdown must not be classified as broken_after_output: %+v", out)
		}
		if out.FirstOutputAt != nil || out.Usage != nil || out.Rerouted {
			t.Fatalf("uncommitted shutdown should clear FirstOutputAt/Usage/Rerouted: %+v", out)
		}
		if last := out.Attempts[len(out.Attempts)-1]; last.FirstOutputAt != nil {
			t.Fatalf("last attempt kept FirstOutputAt on uncommitted shutdown: %+v", last)
		}
	})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

type onCloseReadCloser struct {
	io.ReadCloser
	onClose func()
}

func (c *onCloseReadCloser) Close() error {
	err := c.ReadCloser.Close()
	if c.onClose != nil {
		c.onClose()
	}
	return err
}

type failingWriteResponseWriter struct {
	header http.Header
	code   int
}

func (f *failingWriteResponseWriter) Header() http.Header  { return f.header }
func (f *failingWriteResponseWriter) WriteHeader(code int) { f.code = code }
func (f *failingWriteResponseWriter) Write([]byte) (int, error) {
	return 0, errors.New("client write failed")
}
