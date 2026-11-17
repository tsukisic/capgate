package proxy

import (
	"bytes"
	"encoding/json"
	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/protocol"
	"github.com/tsukisic/gateway/internal/protocol/chat"
	"github.com/tsukisic/gateway/internal/protocol/responses"
	"github.com/tsukisic/gateway/internal/route"
	"testing"
)

func TestCandidateBodies(t *testing.T) {
	for _, entry := range []protocol.Protocol{protocol.ProtocolChat, protocol.ProtocolResponses} {
		t.Run(string(entry), func(t *testing.T) {
			raw := []byte(`{"model":"cap","messages":[{"role":"user","content":"hello"}],"stream":true,"seed":42,"stream_options":{"extra":true}}`)
			request := Request{Protocol: entry}
			var err error
			if entry == protocol.ProtocolChat {
				request.IR, err = chat.Parse(raw)
			} else {
				raw = []byte(`{"model":"cap","input":"hello","store":true,"stream":true,"metadata":{"tag":"keep"}}`)
				parsed, e := responses.Parse(raw)
				err = e
				request.IR = parsed.IR
			}
			if err != nil {
				t.Fatal(err)
			}
			request.Raw = raw
			original := bytes.Clone(raw)
			for _, out := range []protocol.Protocol{protocol.ProtocolChat, protocol.ProtocolResponses, entry} {
				candidate := route.Candidate{Model: "candidate-" + string(out), Upstream: config.Upstream{Protocol: out}}
				body, _, err := request.bodyFor(candidate)
				if err != nil {
					t.Fatal(err)
				}
				var fields map[string]json.RawMessage
				if err := json.Unmarshal(body, &fields); err != nil {
					t.Fatal(err)
				}
				if string(fields["model"]) != `"`+candidate.Model+`"` {
					t.Fatalf("%s", body)
				}
				if out == entry {
					if entry == protocol.ProtocolResponses {
						if string(fields["store"]) != "false" || fields["metadata"] == nil {
							t.Fatalf("%s", body)
						}
					} else {
						var options map[string]bool
						_ = json.Unmarshal(fields["stream_options"], &options)
						if !options["include_usage"] || !options["extra"] || fields["seed"] == nil {
							t.Fatalf("%s", body)
						}
					}
				}
			}
			if !bytes.Equal(request.Raw, original) || request.IR.Model != "cap" {
				t.Fatal("candidate changed entrance request")
			}
		})
	}
}
