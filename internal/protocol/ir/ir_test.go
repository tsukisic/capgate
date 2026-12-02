package ir_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/tsukisic/gateway/internal/protocol/chat"
	"github.com/tsukisic/gateway/internal/protocol/ir"
	"github.com/tsukisic/gateway/internal/protocol/responses"
)

func TestInterleavedToolArguments(t *testing.T) {
	var c ir.Collector
	for _, e := range []ir.Event{
		{Kind: ir.EventToolCallStart, Index: 7, CallID: "b", Name: "second"},
		{Kind: ir.EventToolCallStart, Index: 2, CallID: "a", Name: "first"},
		{Kind: ir.EventToolArgsDelta, Index: 2, Text: `{"city":`},
		{Kind: ir.EventToolArgsDelta, Index: 7, Text: `{"count":`},
		{Kind: ir.EventToolArgsDelta, Index: 2, Text: `"Tokyo"}`},
		{Kind: ir.EventToolArgsDelta, Index: 7, Text: `2}`},
	} {
		c.Add(e)
	}
	r, err := c.Result()
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Parts) != 2 || r.Parts[0].CallID != "b" || string(r.Parts[0].Args) != `{"count":2}` || r.Parts[1].CallID != "a" || string(r.Parts[1].Args) != `{"city":"Tokyo"}` {
		t.Fatalf("%+v", r)
	}
}

func TestTextPartTransitions(t *testing.T) {
	var collector ir.Collector
	collector.Add(ir.Event{Kind: ir.EventReasoningDelta, Text: "think"})
	collector.Add(ir.Event{Kind: ir.EventReasoningDelta, Text: " more"})
	collector.Add(ir.Event{Kind: ir.EventTextDelta, Text: "hello"})
	if _, err := collector.Result(); err != nil {
		t.Fatal(err)
	}
	collector.Add(ir.Event{Kind: ir.EventTextDelta, Text: " world"})
	collector.Add(ir.Event{Kind: ir.EventReasoningDelta, Text: "again"})
	result, err := collector.Result()
	if err != nil || len(result.Parts) != 3 || result.Parts[0].Text != "think more" || result.Parts[1].Text != "hello world" || result.Parts[2].Text != "again" {
		t.Fatalf("%+v %v", result, err)
	}
}

func TestAffinityFingerprintCrossProtocolAndMultiTurn(t *testing.T) {
	chatReq, err := chat.Parse([]byte(`{
		"model": "chat-default",
		"prompt_cache_key": "sess-1",
		"messages": [
			{"role": "system", "content": "You are concise."},
			{"role": "user", "content": "Check Redis memory"}
		],
		"tools": [{
			"type": "function",
			"function": {
				"name": "search_knowledge",
				"description": "Search docs",
				"parameters": {"type": "object", "properties": {"query": {"type": "string"}}}
			}
		}]
	}`))
	if err != nil {
		t.Fatalf("chat.Parse: %v", err)
	}
	if chatReq.PromptCacheKey != "sess-1" {
		t.Fatalf("chat prompt_cache_key = %q, want sess-1", chatReq.PromptCacheKey)
	}

	respParsed, err := responses.Parse([]byte(`{
		"model": "chat-default",
		"prompt_cache_key": "sess-1",
		"instructions": "You are concise.",
		"input": [
			{"type": "message", "role": "user", "content": [{"type": "input_text", "text": "Check Redis memory"}]}
		],
		"tools": [{
			"type": "function",
			"name": "search_knowledge",
			"description": "Search docs",
			"parameters": {
				"type": "object",
				"properties": {
					"query": {"type": "string"}
				}
			}
		}]
	}`))
	if err != nil {
		t.Fatalf("responses.Parse: %v", err)
	}
	if respParsed.IR.PromptCacheKey != "sess-1" {
		t.Fatalf("responses prompt_cache_key = %q, want sess-1", respParsed.IR.PromptCacheKey)
	}

	fpChat := chatReq.AffinityFingerprint()
	fpResp := respParsed.IR.AffinityFingerprint()
	if fpChat == "" || fpChat != fpResp {
		t.Fatalf("cross-protocol fingerprint mismatch: chat=%q responses=%q", fpChat, fpResp)
	}

	// Appending subsequent assistant/tool/user turns keeps the prefix fingerprint stable.
	turn2 := chatReq
	turn2.Messages = append(append([]ir.Message(nil), chatReq.Messages...),
		ir.Message{Role: ir.RoleAssistant, Parts: []ir.Part{{Kind: ir.PartToolCall, CallID: "c1", Name: "search_knowledge", Args: json.RawMessage(`{"query":"redis"}`)}}},
		ir.Message{Role: ir.RoleTool, Parts: []ir.Part{{Kind: ir.PartToolResult, CallID: "c1", Text: "memory notes"}}},
	)
	if fpTurn2 := turn2.AffinityFingerprint(); fpTurn2 != fpChat {
		t.Fatalf("multi-turn fingerprint drifted: turn1=%q turn2=%q", fpChat, fpTurn2)
	}
	if chatReq.InToolLoop() {
		t.Fatal("initial user turn should not report InToolLoop")
	}
	if !turn2.InToolLoop() {
		t.Fatal("turn ending with tool result should report InToolLoop")
	}

	// Changing the first user turn changes the fingerprint.
	other := chatReq
	other.Messages = []ir.Message{
		chatReq.Messages[0],
		{Role: ir.RoleUser, Parts: []ir.Part{{Kind: ir.PartText, Text: "Different question"}}},
	}
	if other.AffinityFingerprint() == fpChat {
		t.Fatal("expected distinct fingerprint for different conversation")
	}
}

func TestEstimateInputTokensIgnoresBase64ImageBloat(t *testing.T) {
	largeBase64 := "data:image/png;base64," + strings.Repeat("A", 2*1024*1024)
	req := ir.Request{
		Model: "chat-default",
		Messages: []ir.Message{
			{Role: ir.RoleSystem, Parts: []ir.Part{{Kind: ir.PartText, Text: "Describe this image."}}},
			{Role: ir.RoleUser, Parts: []ir.Part{
				{Kind: ir.PartText, Text: "这张图里有什么？"},
				{Kind: ir.PartImage, URL: largeBase64},
			}},
		},
	}
	got := req.EstimateInputTokens()
	if got < 1000 || got > 2000 {
		t.Fatalf("EstimateInputTokens with 2MiB base64 image = %d, want bounded ~1000-2000", got)
	}
	gotWithRaw := req.EstimateInputTokensWithRaw(int64(len(largeBase64)) + 200)
	if gotWithRaw < 1000 || gotWithRaw > 2000 {
		t.Fatalf("EstimateInputTokensWithRaw with 2MiB base64 image = %d, want bounded ~1000-2000", gotWithRaw)
	}

	// Large unmapped passthrough fields (e.g. response_format.json_schema) must
	// still be accounted for by EstimateInputTokensWithRaw.
	shortReq := ir.Request{
		Model:    "chat-default",
		Messages: []ir.Message{{Role: ir.RoleUser, Parts: []ir.Part{{Kind: ir.PartText, Text: "hi"}}}},
	}
	const schemaBytes = 150 * 1024
	if est := shortReq.EstimateInputTokensWithRaw(schemaBytes); est < schemaBytes/3 {
		t.Fatalf("EstimateInputTokensWithRaw(%d) = %d, expected >= %d for unmapped passthrough payload", schemaBytes, est, schemaBytes/3)
	}
}

func TestEstimateInputTokensDeduplicatesToolResultCallIDAndCountsToolCallID(t *testing.T) {
	longID := strings.Repeat("id", 300) // 600 ASCII chars -> 200 tokens
	singlePart := ir.Request{
		Messages: []ir.Message{{
			Role:  ir.RoleTool,
			Parts: ir.ToolResultParts([]ir.Part{{Kind: ir.PartText, Text: "a"}}, longID),
		}},
	}
	manyParts := ir.Request{
		Messages: []ir.Message{{
			Role: ir.RoleTool,
			Parts: ir.ToolResultParts([]ir.Part{
				{Kind: ir.PartText, Text: "a"},
				{Kind: ir.PartText, Text: "b"},
				{Kind: ir.PartText, Text: "c"},
				{Kind: ir.PartText, Text: "d"},
				{Kind: ir.PartText, Text: "e"},
			}, longID),
		}},
	}
	diff := manyParts.EstimateInputTokens() - singlePart.EstimateInputTokens()
	// 4 extra 1-char parts should add only ~20 tokens (overhead + 1 token each), not 4 * 200.
	if diff > 40 {
		t.Fatalf("shared tool_result call_id counted repeatedly: single=%d many=%d diff=%d",
			singlePart.EstimateInputTokens(), manyParts.EstimateInputTokens(), diff)
	}

	withCallID := ir.Request{
		Messages: []ir.Message{{
			Role:  ir.RoleAssistant,
			Parts: []ir.Part{{Kind: ir.PartToolCall, CallID: longID, Name: "fn", Args: json.RawMessage(`{}`)}},
		}},
	}
	withoutCallID := ir.Request{
		Messages: []ir.Message{{
			Role:  ir.RoleAssistant,
			Parts: []ir.Part{{Kind: ir.PartToolCall, Name: "fn", Args: json.RawMessage(`{}`)}},
		}},
	}
	if withCallID.EstimateInputTokens()-withoutCallID.EstimateInputTokens() < 150 {
		t.Fatalf("PartToolCall.CallID not counted: with=%d without=%d",
			withCallID.EstimateInputTokens(), withoutCallID.EstimateInputTokens())
	}
}

func TestCrossProtocolBuildPreservesPromptCacheKey(t *testing.T) {
	req := ir.Request{
		Model:          "m1",
		PromptCacheKey: "cache-session-42",
		Messages:       []ir.Message{{Role: ir.RoleUser, Parts: []ir.Part{{Kind: ir.PartText, Text: "hi"}}}},
	}
	chatBody, err := chat.Build(req)
	if err != nil {
		t.Fatalf("chat.Build: %v", err)
	}
	if !strings.Contains(string(chatBody), `"prompt_cache_key":"cache-session-42"`) {
		t.Fatalf("chat.Build dropped prompt_cache_key: %s", chatBody)
	}
	respBody, err := responses.Build(req)
	if err != nil {
		t.Fatalf("responses.Build: %v", err)
	}
	if !strings.Contains(string(respBody), `"prompt_cache_key":"cache-session-42"`) {
		t.Fatalf("responses.Build dropped prompt_cache_key: %s", respBody)
	}
}
