package responses

import (
	"encoding/json"
	"github.com/tsukisic/gateway/internal/protocol/ir"
	"testing"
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
	for _, raw := range []string{
		`{"type":"response.output_item.added","output_index":3,"item":{"type":"function_call","call_id":"a","name":"first"}}`,
		`{"type":"response.output_item.added","output_index":7,"item":{"type":"function_call","call_id":"b","name":"second"}}`,
		`{"type":"response.function_call_arguments.delta","output_index":7,"delta":"{\"b\":"}`,
		`{"type":"response.function_call_arguments.delta","output_index":3,"delta":"{\"a\":1}"}`,
		`{"type":"response.function_call_arguments.delta","output_index":7,"delta":"2}"}`,
		`{"type":"response.completed","response":{"usage":{"input_tokens":1,"output_tokens":2,"total_tokens":3}}}`,
	} {
		if err := d.DecodeChunk([]byte(raw), collector.Add); err != nil {
			t.Fatal(err)
		}
	}
	result, err := collector.Result()
	if err != nil {
		t.Fatal(err)
	}
	if result.Stop != ir.StopReasonToolCalls || len(result.Parts) != 2 || string(result.Parts[0].Args) != `{"a":1}` || string(result.Parts[1].Args) != `{"b":2}` {
		t.Fatalf("%+v", result)
	}
}
