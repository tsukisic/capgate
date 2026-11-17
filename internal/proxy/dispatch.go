package proxy

import (
	"encoding/json"
	"net/http"

	"github.com/tsukisic/gateway/internal/call"
	"github.com/tsukisic/gateway/internal/protocol"
	"github.com/tsukisic/gateway/internal/protocol/chat"
	"github.com/tsukisic/gateway/internal/protocol/ir"
	"github.com/tsukisic/gateway/internal/protocol/responses"
	"github.com/tsukisic/gateway/internal/route"
)

// Dispatch selects the protocol path for one candidate.
func (p *Proxy) Dispatch(w http.ResponseWriter, r *http.Request, c call.Call, candidate route.Candidate, raw []byte, request ir.Request, custom map[string]bool) call.Outcome {
	if c.Protocol == candidate.Upstream.Protocol {
		return p.Forward(w, r, c, candidate, raw)
	}
	request.Model = candidate.Model
	request.Stream = true
	var body []byte
	var err error
	var source EventReader
	if candidate.Upstream.Protocol == protocol.ProtocolResponses {
		body, err = responses.Build(request)
		source = responses.EventReader{}
	} else {
		body, err = chat.Build(request)
		source = chat.EventReader{}
	}
	var output ClientOutput
	if c.Protocol == protocol.ProtocolChat {
		output = chat.NewOutput(w, c.Stream, c.ID, c.Capability, c.StartedAt.Unix())
	} else {
		output = responses.NewOutput(w, c.Stream, c.ID, c.Capability, c.StartedAt.Unix(), custom)
	}
	if err != nil {
		output.WriteError(400, "invalid_request", err.Error())
		return call.Outcome{Status: call.StatusUpstreamError}
	}
	return p.ForwardCross(r, candidate, body, source, output)
}

// ResponsesBody preserves unknown fields while enforcing stateless storage.
func ResponsesBody(data []byte, model string) ([]byte, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return nil, err
	}
	fields["model"], _ = json.Marshal(model)
	fields["store"] = json.RawMessage("false")
	return json.Marshal(fields)
}
