package observe

import (
	"testing"

	"github.com/tsukisic/capgate/internal/protocol/ir"
)

func BenchmarkCitationExtractor2000TokensNoCitation(b *testing.B) {
	deltas := make([]ir.Event, 2000)
	for i := range deltas {
		deltas[i] = ir.Event{Kind: ir.EventTextDelta, Text: "streaming token output "}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ext := NewCitationExtractor()
		for j := range deltas {
			ext.Observe(deltas[j])
		}
		if len(ext.Citations()) != 0 {
			b.Fatal("unexpected citations")
		}
	}
}
