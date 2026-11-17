package responses

import (
	"github.com/tsukisic/gateway/internal/protocol/ir"
	"reflect"
	"testing"
)

func TestCustomWholeAndStream(t *testing.T) {
	whole := `{"status":"completed","output":[{"type":"custom_tool_call","call_id":"c","name":"echo","input":"hello\n世界"}],"usage":{"input_tokens":1,"output_tokens":2,"total_tokens":3}}`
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
		`{"type":"response.completed","response":{"usage":{"input_tokens":1,"output_tokens":2,"total_tokens":3}}}`,
	} {
		if err := decoder.DecodeChunk([]byte(raw), stream.Add); err != nil {
			t.Fatal(err)
		}
	}
	got, err := full.Result()
	if err != nil {
		t.Fatal(err)
	}
	streamed, err := stream.Result()
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, streamed) || got.Stop != ir.StopReasonToolCalls || len(got.Parts) != 1 || string(got.Parts[0].Args) != `{"input":"hello\n世界"}` {
		t.Fatalf("whole %+v stream %+v", got, streamed)
	}
}
