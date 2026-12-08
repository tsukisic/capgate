package responses

import (
	"reflect"
	"testing"

	"github.com/tsukisic/capgate/internal/protocol/ir"
)

func TestCustomWholeAndStream(t *testing.T) {
	whole := `{"status":"completed","output":[{"type":"custom_tool_call","call_id":"c","name":"echo","input":"hello\n世界"}],"usage":{"input_tokens":1,"input_tokens_details":{"cached_tokens":1},"output_tokens":2,"output_tokens_details":{"reasoning_tokens":2},"total_tokens":3}}`
	var decoder Decoder
	var full, stream ir.Collector
	if err := decoder.DecodeResponse([]byte(whole), full.Add); err != nil {
		t.Fatal(err)
	}
	decoder = Decoder{}
	for _, raw := range []string{
		`{"type":"response.output_item.added","output_index":0,"item":{"type":"custom_tool_call","call_id":"c","name":"echo"}}`,
		`{"type":"response.custom_tool_call_input.delta","output_index":0,"delta":"hello\n世界"}`,
		`{"type":"response.custom_tool_call_input.done","output_index":0,"input":"hello\n世界"}`,
		`{"type":"response.completed","response":{"usage":{"input_tokens":1,"input_tokens_details":{"cached_tokens":1},"output_tokens":2,"output_tokens_details":{"reasoning_tokens":2},"total_tokens":3}}}`,
	} {
		if err := decoder.DecodeChunk([]byte(raw), stream.Add); err != nil {
			t.Fatal(err)
		}
	}
	got, err := full.Result()
	if err != nil {
		t.Fatal(err)
	}
	want := &ir.Usage{
		InputTokens: 1, OutputTokens: 2, TotalTokens: 3,
		CachedTokens: new(int64(1)), ReasoningTokens: new(int64(2)),
	}
	if !reflect.DeepEqual(got.Usage, want) {
		t.Fatalf("whole response usage: %+v", got.Usage)
	}
	streamed, err := stream.Result()
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, streamed) || got.Stop != ir.StopReasonToolCalls || len(got.Parts) != 1 || string(got.Parts[0].Args) != `{"input":"hello\n世界"}` {
		t.Fatalf("whole %+v stream %+v", got, streamed)
	}
}

func TestDecodeInStreamRateLimitError(t *testing.T) {
	for _, tc := range []struct {
		name     string
		payload  string
		wantRL   bool
		wantMsg  string
		wantType string
		wantCode string
	}{
		{
			name:     "top-level error with code",
			payload:  `{"type":"error","code":"rate_limit_exceeded","message":"too many requests"}`,
			wantRL:   true,
			wantMsg:  "too many requests",
			wantCode: "rate_limit_exceeded",
		},
		{
			name:     "top-level error with nested error object",
			payload:  `{"type":"error","error":{"type":"rate_limit_error","code":"rate_limit_exceeded","message":"nested limit"}}`,
			wantRL:   true,
			wantMsg:  "nested limit",
			wantType: "rate_limit_error",
			wantCode: "rate_limit_exceeded",
		},
		{
			name:     "response.failed with response.error",
			payload:  `{"type":"response.failed","response":{"status":"failed","error":{"type":"rate_limit_error","code":"rate_limit_exceeded","message":"failed limit"}}}`,
			wantRL:   true,
			wantMsg:  "failed limit",
			wantType: "rate_limit_error",
			wantCode: "rate_limit_exceeded",
		},
		{
			name:     "response.failed non-rate-limit",
			payload:  `{"type":"response.failed","response":{"status":"failed","error":{"type":"server_error","code":"internal","message":"boom"}}}`,
			wantRL:   false,
			wantMsg:  "boom",
			wantType: "server_error",
			wantCode: "internal",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var decoder Decoder
			var got ir.Event
			if err := decoder.DecodeChunk([]byte(tc.payload), func(ev ir.Event) { got = ev }); err != nil {
				t.Fatalf("DecodeChunk error: %v", err)
			}
			if got.Kind != ir.EventError || got.IsRateLimitError() != tc.wantRL || got.Text != tc.wantMsg || got.ErrorType != tc.wantType || got.ErrorCode != tc.wantCode {
				t.Fatalf("got %+v (rl=%v), want msg=%q type=%q code=%q rl=%v", got, got.IsRateLimitError(), tc.wantMsg, tc.wantType, tc.wantCode, tc.wantRL)
			}
		})
	}
}
