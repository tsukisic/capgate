package sse

import (
	"bytes"
	"strings"
	"testing"
)

func buildRealisticOpenAISSEStream(numChunks int) []byte {
	var b bytes.Buffer
	chunk := `data: {"id":"chatcmpl-abc123","object":"chat.completion.chunk","created":1735200000,"model":"gpt-4o","choices":[{"index":0,"delta":{"content":"token "},"finish_reason":null}]}` + "\n\n"
	b.Grow(len(chunk)*numChunks + 32)
	for range numChunks {
		b.WriteString(chunk)
	}
	b.WriteString("data: [DONE]\n\n")
	return b.Bytes()
}

func BenchmarkSSELineReaderAndFramer500Chunks(b *testing.B) {
	stream := buildRealisticOpenAISSEStream(500)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lr := NewLineReader(bytes.NewReader(stream), nil)
		var framer Framer
		frames := 0
		for {
			raw, err := lr.Next()
			if err != nil {
				break
			}
			_, complete, err := framer.AddLine(raw)
			if err != nil {
				b.Fatal(err)
			}
			if complete {
				frames++
			}
		}
		if frames != 501 {
			b.Fatalf("expected 501 frames, got %d", frames)
		}
	}
}

func BenchmarkSSEFramerSingleLineHotLoop(b *testing.B) {
	dataLine := []byte(`data: {"id":"chatcmpl-1","choices":[{"index":0,"delta":{"content":"` + strings.Repeat("hello ", 8) + `"}}]}` + "\n")
	blankLine := []byte("\n")
	var framer Framer
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := framer.AddLine(dataLine); err != nil {
			b.Fatal(err)
		}
		if _, ok, err := framer.AddLine(blankLine); err != nil || !ok {
			b.Fatalf("unexpected frame result ok=%v err=%v", ok, err)
		}
	}
}
