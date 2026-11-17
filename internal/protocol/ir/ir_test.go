package ir_test

import (
	"github.com/tsukisic/gateway/internal/protocol/ir"
	"testing"
)

func TestInterleavedToolArguments(t *testing.T) {
	var c ir.Collector
	for _, e := range []ir.Event{
		{Kind: ir.ToolCallStart, Index: 7, CallID: "b", Name: "second"},
		{Kind: ir.ToolCallStart, Index: 2, CallID: "a", Name: "first"},
		{Kind: ir.ToolArgsDelta, Index: 2, Text: `{"city":`},
		{Kind: ir.ToolArgsDelta, Index: 7, Text: `{"count":`},
		{Kind: ir.ToolArgsDelta, Index: 2, Text: `"Tokyo"}`},
		{Kind: ir.ToolArgsDelta, Index: 7, Text: `2}`},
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
