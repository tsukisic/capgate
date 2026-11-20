package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"testing"

	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/ledger"
	"github.com/tsukisic/gateway/internal/pg/pgtest"
	"github.com/tsukisic/gateway/internal/protocol"
	"github.com/tsukisic/gateway/internal/protocol/chat"
	"github.com/tsukisic/gateway/internal/protocol/ir"
	"github.com/tsukisic/gateway/internal/protocol/responses"
	"github.com/tsukisic/gateway/internal/protocol/sse"
	"github.com/tsukisic/gateway/internal/proxy"
	"github.com/tsukisic/gateway/internal/route"
	"github.com/tsukisic/gateway/internal/upstreamslots"
)

func TestProtocolCombinations(t *testing.T) {
	t.Setenv("REPLAY_KEY", "replay")
	accounting := ledger.New(pgtest.Open(t))
	for _, up := range []protocol.Protocol{protocol.ProtocolChat, protocol.ProtocolResponses} {
		for _, scene := range []string{"text", "tool", "parallel", "reasoning", "length"} {
			t.Run(string(up)+"/"+scene, func(t *testing.T) {
				path := "../protocol/chat/testdata/chat/"
				if up == protocol.ProtocolResponses {
					path = "../protocol/responses/testdata/"
				}
				recording, err := os.ReadFile(path + scene + ".sse")
				if err != nil {
					t.Fatal(err)
				}
				requestData, err := os.ReadFile(path + scene + ".request.json")
				if err != nil {
					t.Fatal(err)
				}
				var scenario ir.Request
				if up == protocol.ProtocolChat {
					scenario, err = chat.Parse(requestData)
				} else {
					var parsed responses.Request
					parsed, err = responses.Parse(requestData)
					scenario = parsed.IR
				}
				if err != nil {
					t.Fatal(err)
				}
				golden, err := os.ReadFile(path + scene + ".result.json")
				if err != nil {
					t.Fatal(err)
				}
				var want ir.Result
				if err := json.Unmarshal(golden, &want); err != nil {
					t.Fatal(err)
				}
				// Non-streaming replay uses the same recorded answer and usage.
				var whole []byte
				if up == protocol.ProtocolChat {
					whole, err = chat.EncodeResult(want, "replay", "real-model", 1)
				} else {
					whole, err = responses.EncodeResult(want, "replay", "real-model", 1, nil)
				}
				if err != nil {
					t.Fatal(err)
				}
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					expectedPath := "/chat/completions"
					if up == protocol.ProtocolResponses {
						expectedPath = "/responses"
					}
					if r.URL.Path != expectedPath {
						t.Errorf("path %s", r.URL.Path)
					}
					var request struct {
						Model  string            `json:"model"`
						Stream bool              `json:"stream"`
						Store  bool              `json:"store"`
						Tools  []json.RawMessage `json:"tools"`
					}
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
						t.Error(err)
					}
					if request.Model != "real-model" || request.Store || len(request.Tools) != len(scenario.Tools) {
						t.Errorf("request %+v", request)
					}
					if request.Stream {
						w.Header().Set("Content-Type", "text/event-stream")
						_, _ = w.Write(recording)
					} else {
						w.Header().Set("Content-Type", "application/json")
						_, _ = w.Write(whole)
					}
				}))
				defer upstream.Close()
				log := slog.New(slog.NewTextHandler(io.Discard, nil))
				cfg := config.Config{Upstreams: []config.Upstream{{MaxConcurrency: 1, ID: "up", BaseURL: upstream.URL, Protocol: up, APIKeyEnv: "REPLAY_KEY"}}, Capabilities: []config.Capability{{Name: "test", Kind: config.CapabilityChat, Candidates: []config.Candidate{{Upstream: "up", Model: "real-model"}}}}}
				router := New(log, func(context.Context) error { return nil })
				mountTestV1(router, NewV1(log, route.New(cfg), proxy.New(upstreamslots.New(cfg.Upstreams)), accounting))
				for _, in := range []protocol.Protocol{protocol.ProtocolChat, protocol.ProtocolResponses} {
					for _, stream := range []bool{false, true} {
						t.Run(string(in)+"/"+map[bool]string{false: "nonstream", true: "stream"}[stream], func(t *testing.T) {
							request := scenario
							request.Model = "test"
							request.Stream = stream
							var raw []byte
							endpoint := "/v1/chat/completions"
							if in == protocol.ProtocolChat {
								raw, err = chat.Build(request)
							} else {
								raw, err = responses.Build(request)
								endpoint = "/v1/responses"
							}
							if err != nil {
								t.Fatal(err)
							}
							w := httptest.NewRecorder()
							router.ServeHTTP(w, httptest.NewRequest("POST", endpoint, bytes.NewReader(raw)))
							if w.Code != 200 {
								t.Fatalf("%d %s", w.Code, w.Body.String())
							}
							var got ir.Collector
							if stream {
								readEvents := (chat.EventReader{}).Read
								if in == protocol.ProtocolResponses {
									readEvents = (responses.EventReader{}).Read
								}
								nextTool := 0
								err = readEvents(sse.NewLineReader(w.Body, nil), func(e ir.Event) error {
									if in == protocol.ProtocolChat && e.Kind == ir.EventToolCallStart {
										if e.Index != nextTool {
											t.Fatalf("Chat tool index = %d, want %d", e.Index, nextTool)
										}
										nextTool++
									}
									got.Add(e)
									return nil
								})
							} else {
								if in == protocol.ProtocolChat {
									var d chat.Decoder
									err = d.DecodeResponse(w.Body.Bytes(), got.Add)
								} else {
									var d responses.Decoder
									err = d.DecodeResponse(w.Body.Bytes(), got.Add)
								}
							}
							if err != nil {
								t.Fatal(err)
							}
							result, err := got.Result()
							if err != nil {
								t.Fatal(err)
							}
							normalizeArgs(result.Parts)
							normalizeArgs(want.Parts)
							if !reflect.DeepEqual(result, want) {
								t.Fatalf("got %+v\nwant %+v", result, want)
							}
						})
					}
				}
			})
		}
	}
}

func normalizeArgs(parts []ir.Part) {
	for i := range parts {
		if len(parts[i].Args) > 0 {
			var compact bytes.Buffer
			if err := json.Compact(&compact, parts[i].Args); err == nil {
				parts[i].Args = compact.Bytes()
			}
		}
	}
}
