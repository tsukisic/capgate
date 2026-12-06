package responses_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/tsukisic/capgate/internal/protocol/chat"
	"github.com/tsukisic/capgate/internal/protocol/ir"
	"github.com/tsukisic/capgate/internal/protocol/responses"
	"github.com/tsukisic/capgate/internal/protocol/sse"
)

func TestRecordedChat(t *testing.T) {
	for _, name := range []string{"text", "reasoning", "tool", "parallel", "length"} {
		t.Run(name, func(t *testing.T) {
			data, err := os.ReadFile("../chat/testdata/chat/" + name + ".sse")
			if err != nil {
				t.Fatal(err)
			}
			var output bytes.Buffer
			encoder := responses.NewEncoder(&output, "test", "m", 1, nil)
			var encodeErr error
			if err := chat.Decode(bytes.NewReader(data), func(ev ir.Event) {
				if encodeErr == nil {
					encodeErr = encoder.Encode(ev)
				}
			}); err != nil {
				t.Fatal(err)
			}
			if encodeErr != nil {
				t.Fatal(encodeErr)
			}
			if err := encoder.Close(); err != nil {
				t.Fatal(err)
			}
			frames := sse.NewReader(&output)
			sequence := 0
			types := []string{}
			var terminal map[string]json.RawMessage
			for {
				frame, err := frames.Next()
				if err != nil {
					break
				}
				var ev struct {
					Type     string                     `json:"type"`
					Sequence int                        `json:"sequence_number"`
					Response map[string]json.RawMessage `json:"response"`
				}
				if err := json.Unmarshal(frame.Data, &ev); err != nil {
					t.Fatal(err)
				}
				if ev.Sequence != sequence {
					t.Fatalf("sequence %d: %+v", sequence, ev)
				}
				sequence++
				types = append(types, ev.Type)
				if ev.Response != nil {
					terminal = ev.Response
				}
			}
			last := "response.completed"
			if name == "length" {
				last = "response.incomplete"
			}
			if len(types) < 4 || types[0] != "response.created" || types[1] != "response.in_progress" || types[len(types)-1] != last {
				t.Fatalf("events: %v", types)
			}
			golden, err := os.ReadFile("../chat/testdata/chat/" + name + ".result.json")
			if err != nil {
				t.Fatal(err)
			}
			var result ir.Result
			if err := json.Unmarshal(golden, &result); err != nil {
				t.Fatal(err)
			}
			encoded, err := responses.EncodeResult(result, "test", "m", 1, nil)
			if err != nil {
				t.Fatal(err)
			}
			var expected map[string]json.RawMessage
			if err := json.Unmarshal(encoded, &expected); err != nil {
				t.Fatal(err)
			}
			for _, field := range []string{"status", "output", "usage", "incomplete_details"} {
				var a, b any
				_ = json.Unmarshal(terminal[field], &a)
				_ = json.Unmarshal(expected[field], &b)
				normalizeArguments(a)
				normalizeArguments(b)
				aa, _ := json.Marshal(a)
				bb, _ := json.Marshal(b)
				if !bytes.Equal(aa, bb) {
					t.Fatalf("%s got %s want %s", field, aa, bb)
				}
			}
		})
	}
}

func TestHistory(t *testing.T) {
	r, err := responses.Parse([]byte(`{"model":"m","instructions":"rules","reasoning":{"effort":"high"},"input":[{"role":"user","content":[{"type":"input_text","text":"go"}]},{"type":"function_call","call_id":"a","name":"one","arguments":"{}"},{"type":"custom_tool_call","call_id":"b","name":"patch","input":"change"},{"type":"function_call_output","call_id":"a","output":"done"},{"type":"custom_tool_call_output","call_id":"b","output":"ok"}],"tools":[{"type":"custom","name":"patch"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if len(r.IR.Messages) != 5 || len(r.IR.Messages[2].Parts) != 2 || r.IR.Messages[3].Parts[0].CallID != "a" || !r.Custom["patch"] || r.IR.ReasoningEffort != "high" {
		t.Fatalf("%+v", r)
	}
	body, err := chat.Build(r.IR)
	if err != nil {
		t.Fatal(err)
	}
	for _, fragment := range []string{`"tool_call_id":"a"`, `"tool_call_id":"b"`, `"reasoning_effort":"high"`, `\"input\":\"change\"`} {
		if !strings.Contains(string(body), fragment) {
			t.Fatalf("missing %s in %s", fragment, body)
		}
	}
}

func TestUnsupported(t *testing.T) {
	for _, raw := range []string{`{"model":"m","input":"hi","previous_response_id":"x"}`, `{"model":"m","input":"hi","tools":[{"type":"web_search"}]}`, `{"model":"m","input":[{"type":"unknown"}]}`} {
		if _, err := responses.Parse([]byte(raw)); err == nil || !strings.Contains(err.Error(), "unsupported_feature") {
			t.Fatalf("%s: %v", raw, err)
		}
	}
}

func normalizeArguments(value any) {
	switch v := value.(type) {
	case map[string]any:
		if args, ok := v["arguments"].(string); ok {
			var parsed any
			if json.Unmarshal([]byte(args), &parsed) == nil {
				v["arguments"] = parsed
			}
		}
		for _, child := range v {
			normalizeArguments(child)
		}
	case []any:
		for _, child := range v {
			normalizeArguments(child)
		}
	}
}

func TestCodexRecordings(t *testing.T) {
	for _, name := range []string{"codex-initial", "codex-tool-history", "codex-final-history"} {
		raw, err := os.ReadFile("../../../testdata/responses/" + name + ".json")
		if err != nil {
			t.Fatal(err)
		}
		parsed, err := responses.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		if parsed.IR.Model != "chat-default" || !parsed.IR.Stream || parsed.IR.ReasoningEffort != "low" || len(parsed.IR.Tools) != 4 {
			t.Fatalf("%s: %+v", name, parsed)
		}
		if _, err := chat.Build(parsed.IR); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCustomToolEncoding(t *testing.T) {
	var output bytes.Buffer
	encoder := responses.NewEncoder(&output, "custom", "m", 1, map[string]bool{"patch": true})
	for _, ev := range []ir.Event{{Kind: ir.EventToolCallStart, Index: 3, Name: "patch", CallID: "call"}, {Kind: ir.EventToolArgsDelta, Index: 3, Text: `{"input":"hello\n`}, {Kind: ir.EventToolArgsDelta, Index: 3, Text: `世界"}`}, {Kind: ir.EventStop, Stop: ir.StopReasonToolCalls}} {
		if err := encoder.Encode(ev); err != nil {
			t.Fatal(err)
		}
	}
	if err := encoder.Close(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), `"input":"hello\n世界"`) || !strings.Contains(output.String(), "response.custom_tool_call_input.done") {
		t.Fatal(output.String())
	}
}

func TestInputErrorLocations(t *testing.T) {
	for _, tc := range []struct {
		raw, location string
		unsupported   bool
	}{
		{`{"model":"m","input":[{"type":"message","role":"user","content":"hi"},{"type":"x"}]}`, `input[1].type "x"`, true},
		{`{"model":"m","input":[{"type":"function_call","call_id":"c","name":"f","arguments":"[]"}]}`, "input[0]: arguments", false},
		{`{"model":"m","input":[{"role":"unknown"}]}`, "input[0].role", false},
		{`{"model":"m","input":[{"role":"user","content":[{"type":"x"}]}]}`, `input[0].content: [0].type "x"`, true},
	} {
		_, err := responses.Parse([]byte(tc.raw))
		if err == nil || !strings.Contains(err.Error(), tc.location) || errors.Is(err, responses.ErrUnsupportedFeature) != tc.unsupported {
			t.Fatalf("%s: %v", tc.raw, err)
		}
	}
	r, err := responses.Parse([]byte(`{"model":"m","input":[{"role":"developer","content":"d"},{"role":"system","content":"s"}]}`))
	if err != nil || r.IR.Messages[0].Role != ir.RoleSystem || r.IR.Messages[1].Role != ir.RoleSystem {
		t.Fatalf("%+v %v", r, err)
	}
}

func TestTruncatedCustomToolKeepsIncompleteResponse(t *testing.T) {
	events := []ir.Event{
		{Kind: ir.EventToolCallStart, Index: 0, Name: "patch", CallID: "call"},
		{Kind: ir.EventToolArgsDelta, Index: 0, Text: `{"input":"partial`},
		{Kind: ir.EventStop, Stop: ir.StopReasonLength},
	}
	var output bytes.Buffer
	encoder := responses.NewEncoder(&output, "cut", "m", 1, map[string]bool{"patch": true})
	var collector ir.Collector
	for _, ev := range events {
		collector.Add(ev)
		if err := encoder.Encode(ev); err != nil {
			t.Fatal(err)
		}
	}
	if err := encoder.Close(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), "event: response.incomplete") || !strings.Contains(output.String(), `"type":"custom_tool_call","status":"incomplete"`) {
		t.Fatal(output.String())
	}
	result, err := collector.Result()
	if err != nil {
		t.Fatal(err)
	}
	whole, err := responses.EncodeResult(result, "cut", "m", 1, map[string]bool{"patch": true})
	if err != nil || !strings.Contains(string(whole), `"status":"incomplete"`) || !strings.Contains(string(whole), `"reason":"max_output_tokens"`) {
		t.Fatalf("%s %v", whole, err)
	}
}

func TestImageOnlyToolOutputKeepsCallID(t *testing.T) {
	r, err := responses.Parse([]byte(`{"model":"m","input":[{"type":"function_call","call_id":"c","name":"shot","arguments":"{}"},{"type":"function_call_output","call_id":"c","output":[{"type":"input_image","image_url":"https://example.org/a.png"}]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	body, err := chat.Build(r.IR)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(body, []byte(`"role":"tool","content":[{"type":"text","text":""},{"type":"image_url","image_url":{"url":"https://example.org/a.png"}}],"tool_call_id":"c"`)) {
		t.Fatalf("%s", body)
	}
}
