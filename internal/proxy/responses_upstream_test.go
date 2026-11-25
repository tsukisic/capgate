package proxy

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/tsukisic/gateway/internal/call"
	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/protocol"
	"github.com/tsukisic/gateway/internal/protocol/chat"
	"github.com/tsukisic/gateway/internal/protocol/responses"
	"github.com/tsukisic/gateway/internal/route"
)

func TestResponsesFailuresAndAccounting(t *testing.T) {
	recording, err := os.ReadFile("../protocol/responses/testdata/text.sse")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, stream string
		want         call.Status
		usage        bool
	}{
		{"completed", string(recording), call.StatusSucceeded, true},
		{"disconnect", "", call.StatusBrokenStream, false},
		{"chat_done_is_not_responses_terminal", "data: [DONE]\n\n", call.StatusBrokenStream, false},
		{"failed", "data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"message\":\"failed\"}}}\n\n", call.StatusUpstreamError, false},
		{"error", "data: {\"type\":\"error\",\"message\":\"bad\"}\n\n", call.StatusUpstreamError, false},
		{"incomplete", "data: {\"type\":\"response.incomplete\",\"response\":{\"incomplete_details\":{\"reason\":\"content_filter\"},\"usage\":{\"input_tokens\":1,\"output_tokens\":2,\"total_tokens\":3}}}\n\n", call.StatusSucceeded, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("TEST_RESPONSES_KEY", "replay")
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, tc.stream) }))
			defer up.Close()
			candidate := route.Candidate{Upstream: config.Upstream{ID: "replay", BaseURL: up.URL, Protocol: protocol.ProtocolResponses, APIKeyEnv: "TEST_RESPONSES_KEY"}, Model: "m"}
			w := httptest.NewRecorder()
			r := httptest.NewRequest("POST", "/", bytes.NewReader(nil))
			out := newTestProxy().forwardCrossProtocol(r, candidate, []byte(`{}`), responses.EventReader{}, false, chat.NewOutput(w, false, "r", "m", 1), nil)
			if out.Status != tc.want {
				t.Fatalf("%+v", out)
			}
			if tc.usage && (out.Usage == nil || out.Attempts[0].FirstByteAt == nil) {
				t.Fatalf("missing accounting %+v", out)
			}
			if tc.name == "completed" && out.FirstOutputAt == nil {
				t.Fatal("missing first content time")
			}
			if !tc.usage && w.Body.Len() != 0 {
				t.Fatalf("status %d", w.Code)
			}
			direct := httptest.NewRecorder()
			passthrough := newTestProxy().forwardSameProtocol(direct, r, call.Call{Stream: true}, candidate, nil, nil, nil)
			if tc.want == call.StatusSucceeded && passthrough.Status != tc.want {
				t.Fatalf("passthrough %+v", passthrough)
			}
			if tc.want != call.StatusSucceeded && passthrough.Status == call.StatusSucceeded {
				t.Fatal("premature successful completion")
			}
			if direct.Body.String() != tc.stream {
				t.Fatalf("passthrough bytes changed: %q", direct.Body.String())
			}

		})
	}
}
