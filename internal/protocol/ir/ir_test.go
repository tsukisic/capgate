package ir_test

import (
	"github.com/tsukisic/gateway/internal/protocol/ir"
	"testing"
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
