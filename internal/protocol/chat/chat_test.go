package chat_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/tsukisic/capgate/internal/protocol/chat"
	"github.com/tsukisic/capgate/internal/protocol/ir"
)

func read(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile("testdata/chat/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestRecordings(t *testing.T) {
	for _, name := range []string{"text", "tool", "parallel", "reasoning", "length"} {
		t.Run(name, func(t *testing.T) {
			raw := read(t, name+".sse")
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = w.Write(raw)
			}))
			defer server.Close()
			resp, err := http.Get(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = resp.Body.Close() }()
			var collector ir.Collector
			var encoded bytes.Buffer
			encoder := chat.NewEncoder(&encoded, "test-response", "test-model", 1)
			var encodeErr error
			err = chat.Decode(resp.Body, func(e ir.Event) {
				collector.Add(e)
				if encodeErr == nil {
					encodeErr = encoder.Encode(e)
				}
			})
			if err != nil || encodeErr != nil {
				t.Fatalf("decode=%v encode=%v", err, encodeErr)
			}
			if err = encoder.Close(); err != nil {
				t.Fatal(err)
			}
			result, err := collector.Result()
			if err != nil {
				t.Fatal(err)
			}
			var expected ir.Result
			if err = json.Unmarshal(read(t, name+".result.json"), &expected); err != nil {
				t.Fatal(err)
			}
			if !equalResults(result, expected) {
				t.Fatalf("result:\n%+v\nwant:\n%+v", result, expected)
			}
			var again ir.Collector
			if err = chat.Decode(&encoded, again.Add); err != nil {
				t.Fatal(err)
			}
			second, err := again.Result()
			if err != nil || !reflect.DeepEqual(result, second) {
				t.Fatalf("stream round trip: %+v %v", second, err)
			}
			whole, err := chat.EncodeResult(result, "test-response", "test-model", 1)
			if err != nil {
				t.Fatal(err)
			}
			var decoder chat.Decoder
			var nonstream ir.Collector
			if err = decoder.DecodeResponse(whole, nonstream.Add); err != nil {
				t.Fatal(err)
			}
			third, err := nonstream.Result()
			if err != nil || !reflect.DeepEqual(result, third) {
				t.Fatalf("whole round trip: %+v %v", third, err)
			}
			request, err := chat.Parse(read(t, name+".request.json"))
			if err != nil {
				t.Fatal(err)
			}
			body, err := chat.Build(request)
			if err != nil {
				t.Fatal(err)
			}
			rebuilt, err := chat.Parse(body)
			if err != nil || !equalJSON(request, rebuilt) {
				t.Fatalf("request round trip: %+v %v", rebuilt, err)
			}
		})
	}
}

func TestRequestMappings(t *testing.T) {
	raw := []byte(`{"model":"m","messages":[{"role":"system","content":"rules"},{"role":"user","content":[{"type":"text","text":"look"},{"type":"image_url","image_url":{"url":"https://example.org/a.png"}}]},{"role":"assistant","content":null,"reasoning_content":"think","tool_calls":[{"id":"c","type":"function","function":{"name":"lookup","arguments":"{}"}}]},{"role":"tool","tool_call_id":"c","content":"sunny"}],"tools":[{"type":"function","function":{"name":"lookup","description":"weather","parameters":{"type":"object"},"strict":false}}],"tool_choice":{"type":"function","function":{"name":"lookup"}},"temperature":0,"top_p":0.7,"max_completion_tokens":256,"parallel_tool_calls":false,"stream":true,"stop":["END"],"reasoning_effort":"high"}`)
	r, err := chat.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	if r.ToolChoice == nil || r.ToolChoice.Mode != ir.ToolChoiceFunction || r.ToolChoice.Name != "lookup" || r.TopP == nil || *r.TopP != 0.7 || r.Temperature == nil || *r.Temperature != 0 || r.MaxTokens != 256 || r.ParallelToolCalls == nil || *r.ParallelToolCalls {
		t.Fatalf("request: %+v", r)
	}
	b, err := chat.Build(r)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err = json.Unmarshal(b, &fields); err != nil {
		t.Fatal(err)
	}
	if fields["stop"] != nil || string(fields["reasoning_effort"]) != `"high"` || string(fields["max_tokens"]) != "256" {
		t.Fatalf("fields: %s", b)
	}
	rebuilt, err := chat.Parse(b)
	if err != nil || !equalJSON(r, rebuilt) {
		t.Fatalf("request roundtrip: %+v %v", rebuilt, err)
	}
	for _, mode := range []string{"auto", "none", "required"} {
		r, err = chat.Parse([]byte(`{"model":"m","messages":[{"role":"user","content":"hi"}],"tool_choice":"` + mode + `"}`))
		if err != nil || string(r.ToolChoice.Mode) != mode {
			t.Fatalf("mode %s: %v", mode, err)
		}
	}
	r, err = chat.Parse([]byte(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	b, err = chat.Build(r)
	if err != nil {
		t.Fatal(err)
	}
	if r.ToolChoice != nil || r.TopP != nil || bytes.Contains(b, []byte("tool_choice")) {
		t.Fatalf("unset fields: %s", b)
	}
}

func TestStreamFraming(t *testing.T) {
	var c ir.Collector
	err := chat.Decode(strings.NewReader(": heartbeat\r\ndata:\r\n\r\ndata: {\"choices\":\r\ndata: [{\"delta\":{\"content\":\"hello\"}}]}\r\n\r\ndata: [DONE]\r\n\r\n"), c.Add)
	if err != nil {
		t.Fatal(err)
	}
	r, err := c.Result()
	if err != nil || len(r.Parts) != 1 || r.Parts[0].Text != "hello" {
		t.Fatalf("%+v %v", r, err)
	}
	if err = chat.Decode(strings.NewReader("data: {}\n\n"), func(ir.Event) {}); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
}

func equalResults(a, b ir.Result) bool {
	return equalJSON(a, b)
}

func equalJSON(a, b any) bool {
	normalize := func(r any) []byte {
		raw, _ := json.Marshal(r)
		var value any
		_ = json.Unmarshal(raw, &value)
		compact, _ := json.Marshal(value)
		return compact
	}
	return bytes.Equal(normalize(a), normalize(b))
}

func TestStreamToolIndexes(t *testing.T) {
	var buf bytes.Buffer
	encoder := chat.NewEncoder(&buf, "id", "model", 1)
	if err := encoder.Encode(ir.Event{Kind: ir.EventToolCallStart, Index: 0, CallID: "c", Name: "lookup"}); err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(buf.Bytes(), []byte(`"index":0`)) {
		t.Fatalf("missing index: %s", buf.Bytes())
	}
	buf.Reset()
	if err := encoder.Encode(ir.Event{Kind: ir.EventToolArgsDelta, Index: 0, Text: `{}`}); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(buf.Bytes(), []byte(`"name"`)) {
		t.Fatalf("argument delta changes name: %s", buf.Bytes())
	}
}

func TestInvalidRequests(t *testing.T) {
	for _, patch := range []string{`"tool_choice":"invalid"`, `"tool_choice":{"type":"function","function":{}}`, `"messages":[{"role":"tool","content":"result"}]`, `"messages":[{"role":"assistant","tool_calls":[{"type":"function","id":"c","function":{"name":"f","arguments":"[]"}}]}]`} {
		raw := `{"model":"m","messages":[{"role":"user","content":"hello"}],` + patch + `}`
		if _, err := chat.Parse([]byte(raw)); err == nil {
			t.Fatalf("accepted: %s", raw)
		}
	}
}

func TestDeveloperRole(t *testing.T) {
	request, err := chat.Parse([]byte(`{"model":"m","messages":[{"role":"developer","content":"rules"}]}`))
	if err != nil || request.Messages[0].Role != ir.RoleSystem {
		t.Fatalf("%+v %v", request, err)
	}
	body, err := chat.Build(request)
	if err != nil || !bytes.Contains(body, []byte(`"role":"system"`)) {
		t.Fatalf("%s %v", body, err)
	}
}

func TestEmptyTextPartKeepsTextField(t *testing.T) {
	request, err := chat.Parse([]byte(`{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":""},{"type":"image_url","image_url":{"url":"https://example.org/a.png"}}]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	body, err := chat.Build(request)
	if err != nil {
		t.Fatal(err)
	}
	want := `"content":[{"type":"text","text":""},{"type":"image_url","image_url":{"url":"https://example.org/a.png"}}]`
	if !bytes.Contains(body, []byte(want)) {
		t.Fatalf("content: %s", body)
	}
}

func TestStopReasons(t *testing.T) {
	for _, reason := range []ir.StopReason{ir.StopReasonStop, ir.StopReasonLength, ir.StopReasonToolCalls, ir.StopReasonContentFilter, "future_stop"} {
		var decoder chat.Decoder
		var collector ir.Collector
		raw := []byte(`{"choices":[{"delta":{},"finish_reason":"` + string(reason) + `"}]}`)
		if err := decoder.DecodeChunk(raw, collector.Add); err != nil {
			t.Fatal(err)
		}
		result, err := collector.Result()
		if err != nil || result.Stop != reason {
			t.Fatalf("%+v %v", result, err)
		}
	}
}

func TestParseErrorLocation(t *testing.T) {
	raw := []byte(`{"model":"m","messages":[{"role":"user","content":"hi"},{"role":"assistant","tool_calls":[{"id":"c","type":"function","function":{"name":"lookup","arguments":"[]"}}]}]}`)
	_, err := chat.Parse(raw)
	if err == nil || !strings.Contains(err.Error(), "messages[1]: tool_calls[0].function.arguments") {
		t.Fatalf("error location: %v", err)
	}
}

func TestDecodeWireErrorRateLimit(t *testing.T) {
	for _, tc := range []struct {
		name     string
		payload  string
		wantRL   bool
		wantMsg  string
		wantType string
		wantCode string
	}{
		{
			name:     "type rate_limit_error",
			payload:  `{"error":{"message":"slow down","type":"rate_limit_error"}}`,
			wantRL:   true,
			wantMsg:  "slow down",
			wantType: "rate_limit_error",
		},
		{
			name:     "code rate_limit_exceeded",
			payload:  `{"error":{"message":"quota reached","type":"api_error","code":"rate_limit_exceeded"}}`,
			wantRL:   true,
			wantMsg:  "quota reached",
			wantType: "api_error",
			wantCode: "rate_limit_exceeded",
		},
		{
			name:     "numeric code non-rate-limit",
			payload:  `{"error":{"message":"bad upstream","type":"server_error","code":500}}`,
			wantRL:   false,
			wantMsg:  "bad upstream",
			wantType: "server_error",
			wantCode: "500",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var decoder chat.Decoder
			var got ir.Event
			err := decoder.DecodeChunk([]byte(tc.payload), func(ev ir.Event) { got = ev })
			if err == nil {
				t.Fatal("expected error from DecodeChunk")
			}
			if got.Kind != ir.EventError || got.IsRateLimitError() != tc.wantRL || got.Text != tc.wantMsg || got.ErrorType != tc.wantType || got.ErrorCode != tc.wantCode {
				t.Fatalf("got %+v (rl=%v), want msg=%q type=%q code=%q rl=%v", got, got.IsRateLimitError(), tc.wantMsg, tc.wantType, tc.wantCode, tc.wantRL)
			}
		})
	}
}

func TestDecodeReasoningFallback(t *testing.T) {
	t.Run("streaming delta falls back to reasoning when reasoning_content is empty", func(t *testing.T) {
		var decoder chat.Decoder
		var collector ir.Collector
		chunks := []string{
			`{"choices":[{"index":0,"delta":{"role":"assistant","reasoning":"step 1"}}]}`,
			`{"choices":[{"index":0,"delta":{"reasoning":" + step 2"}}]}`,
			`{"choices":[{"index":0,"delta":{"content":"answer"},"finish_reason":"stop"}]}`,
		}
		for _, chunk := range chunks {
			if err := decoder.DecodeChunk([]byte(chunk), collector.Add); err != nil {
				t.Fatal(err)
			}
		}
		res, err := collector.Result()
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Parts) != 2 ||
			res.Parts[0].Kind != ir.PartReasoning || res.Parts[0].Text != "step 1 + step 2" ||
			res.Parts[1].Kind != ir.PartText || res.Parts[1].Text != "answer" {
			t.Fatalf("unexpected parts: %+v", res.Parts)
		}
	})

	t.Run("streaming delta preserves reasoning_content precedence over reasoning", func(t *testing.T) {
		var decoder chat.Decoder
		var collector ir.Collector
		chunk := `{"choices":[{"index":0,"delta":{"reasoning_content":"primary","reasoning":"fallback"},"finish_reason":"stop"}]}`
		if err := decoder.DecodeChunk([]byte(chunk), collector.Add); err != nil {
			t.Fatal(err)
		}
		res, err := collector.Result()
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Parts) != 1 || res.Parts[0].Kind != ir.PartReasoning || res.Parts[0].Text != "primary" {
			t.Fatalf("expected reasoning_content precedence, got %+v", res.Parts)
		}
	})

	t.Run("non-streaming message falls back to reasoning and preserves reasoning_content precedence", func(t *testing.T) {
		for _, tc := range []struct {
			name, body, want string
		}{
			{
				name: "fallback to reasoning",
				body: `{"choices":[{"index":0,"message":{"role":"assistant","reasoning":"openrouter thought","content":"done"},"finish_reason":"stop"}]}`,
				want: "openrouter thought",
			},
			{
				name: "reasoning_content precedence",
				body: `{"choices":[{"index":0,"message":{"role":"assistant","reasoning_content":"native thought","reasoning":"ignored","content":"done"},"finish_reason":"stop"}]}`,
				want: "native thought",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var decoder chat.Decoder
				var collector ir.Collector
				if err := decoder.DecodeResponse([]byte(tc.body), collector.Add); err != nil {
					t.Fatal(err)
				}
				res, err := collector.Result()
				if err != nil {
					t.Fatal(err)
				}
				if len(res.Parts) != 2 ||
					res.Parts[0].Kind != ir.PartReasoning || res.Parts[0].Text != tc.want ||
					res.Parts[1].Kind != ir.PartText || res.Parts[1].Text != "done" {
					t.Fatalf("unexpected parts: %+v", res.Parts)
				}
			})
		}
	})

	t.Run("encoder only writes reasoning_content", func(t *testing.T) {
		var buf bytes.Buffer
		enc := chat.NewEncoder(&buf, "id", "m", 1)
		if err := enc.Encode(ir.Event{Kind: ir.EventReasoningDelta, Text: "think"}); err != nil {
			t.Fatal(err)
		}
		if !bytes.Contains(buf.Bytes(), []byte(`"reasoning_content":"think"`)) || bytes.Contains(buf.Bytes(), []byte(`"reasoning":`)) {
			t.Fatalf("unexpected encoded reasoning frame: %s", buf.Bytes())
		}
	})
}
