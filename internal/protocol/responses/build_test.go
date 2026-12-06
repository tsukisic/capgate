package responses

import (
	"bytes"
	"encoding/json"
	"slices"
	"testing"

	"github.com/tsukisic/capgate/internal/protocol/chat"
	"github.com/tsukisic/capgate/internal/protocol/ir"
)

func TestBuildHistory(t *testing.T) {
	raw, err := Build(ir.Request{Model: "m", MaxTokens: 10, ReasoningEffort: "low", Messages: []ir.Message{
		{Role: ir.RoleSystem, Parts: []ir.Part{{Kind: ir.PartText, Text: "system"}}},
		{Role: ir.RoleAssistant, Parts: []ir.Part{{Kind: ir.PartReasoning, Text: "private"}, {Kind: ir.PartToolCall, CallID: "call", Name: "lookup", Args: json.RawMessage(`{"city":"Tokyo"}`)}}},
		{Role: ir.RoleTool, Parts: []ir.Part{{Kind: ir.PartToolResult, CallID: "call", Text: "sunny"}}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	var wire upstreamRequest
	if err := json.Unmarshal(raw, &wire); err != nil {
		t.Fatal(err)
	}
	if wire.Store || wire.Instructions != "system" || wire.MaxTokens != 10 || wire.Reasoning.Effort != "low" || len(wire.Input) != 2 || wire.Input[0].Type != "function_call" || wire.Input[1].Type != "function_call_output" {
		t.Fatalf("%s", raw)
	}
}

func TestInterleavedOutputIndexes(t *testing.T) {
	var d Decoder
	var collector ir.Collector
	var indexes []int
	for _, raw := range []string{
		`{"type":"response.output_item.added","output_index":3,"item":{"type":"function_call","call_id":"a","name":"first"}}`,
		`{"type":"response.output_item.added","output_index":7,"item":{"type":"function_call","call_id":"b","name":"second"}}`,
		`{"type":"response.function_call_arguments.delta","output_index":7,"delta":"{\"b\":"}`,
		`{"type":"response.function_call_arguments.delta","output_index":3,"delta":"{\"a\":1}"}`,
		`{"type":"response.function_call_arguments.delta","output_index":7,"delta":"2}"}`,
		`{"type":"response.completed","response":{"usage":{"input_tokens":1,"output_tokens":2,"total_tokens":3}}}`,
	} {
		if err := d.DecodeChunk([]byte(raw), func(ev ir.Event) {
			if ev.Kind == ir.EventToolCallStart || ev.Kind == ir.EventToolArgsDelta {
				indexes = append(indexes, ev.Index)
			}
			collector.Add(ev)
		}); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(indexes, []int{0, 1, 1, 0, 1}) {
		t.Fatalf("tool event indexes: %v", indexes)
	}
	result, err := collector.Result()
	if err != nil {
		t.Fatal(err)
	}
	if result.Stop != ir.StopReasonToolCalls || len(result.Parts) != 2 || string(result.Parts[0].Args) != `{"a":1}` || string(result.Parts[1].Args) != `{"b":2}` {
		t.Fatalf("%+v", result)
	}
}

func TestBuildFromChatKeepsEmptyTextAndImageOnlyCallID(t *testing.T) {
	request, err := chat.Parse([]byte(`{"model":"m","messages":[
		{"role":"user","content":"shoot"},
		{"role":"assistant","content":"","tool_calls":[{"id":"c","type":"function","function":{"name":"shot","arguments":"{}"}}]},
		{"role":"tool","tool_call_id":"c","content":[{"type":"image_url","image_url":{"url":"https://example.org/a.png"}}]}
	]}`))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := Build(request)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`{"type":"output_text","text":""}`,
		`"type":"function_call_output","call_id":"c"`,
		`{"type":"input_image","image_url":"https://example.org/a.png"}`,
	} {
		if !bytes.Contains(raw, []byte(want)) {
			t.Fatalf("missing %s in %s", want, raw)
		}
	}
}
