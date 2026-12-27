package chat

import (
	"fmt"
	"strings"
	"testing"
)

func buildLargeChatPayload(numMessages int) []byte {
	var sb strings.Builder
	sb.WriteString(`{"model":"gpt-4o","stream":true,"temperature":0.2,"messages":[`)
	body := strings.Repeat("这是一段真实 Agent 对话上下文，包含工具输出与代码片段。", 15)
	for i := range numMessages {
		if i > 0 {
			sb.WriteByte(',')
		}
		role := "user"
		if i%2 == 1 {
			role = "assistant"
		}
		fmt.Fprintf(&sb, `{"role":%q,"content":%q}`, role, body)
	}
	sb.WriteString(`]}`)
	return []byte(sb.String())
}

func BenchmarkChatRewrite150KBPayload(b *testing.B) {
	raw := buildLargeChatPayload(120) // ~140 KB realistic agentic context
	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := Rewrite(raw, "openai/gpt-4.1")
		if err != nil || len(out) == 0 {
			b.Fatalf("rewrite failed: %v", err)
		}
	}
}
