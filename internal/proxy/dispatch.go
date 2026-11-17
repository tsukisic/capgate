package proxy

import (
	"net/http"
	"time"

	"github.com/tsukisic/gateway/internal/call"
	"github.com/tsukisic/gateway/internal/protocol"
	"github.com/tsukisic/gateway/internal/protocol/chat"
	"github.com/tsukisic/gateway/internal/protocol/ir"
	"github.com/tsukisic/gateway/internal/protocol/responses"
	"github.com/tsukisic/gateway/internal/route"
)

// Request holds the validated entrance request, unchanged between candidates.
type Request struct {
	Protocol protocol.Protocol
	Raw      []byte
	IR       ir.Request
	Custom   map[string]bool
}

// Dispatch selects the protocol path for one candidate.
func (p *Proxy) Dispatch(w http.ResponseWriter, r *http.Request, c call.Call, candidate route.Candidate, request Request) call.Outcome {
	body, source, err := request.bodyFor(candidate)
	var output ClientOutput
	if c.Protocol == protocol.ProtocolChat {
		output = chat.NewOutput(w, c.Stream, c.ID, c.Capability, c.StartedAt.Unix())
	} else {
		output = responses.NewOutput(w, c.Stream, c.ID, c.Capability, c.StartedAt.Unix(), request.Custom)
	}
	if err != nil {
		output.WriteError(400, "invalid_request", err.Error())
		return call.Outcome{Status: call.StatusRejected, EndedAt: time.Now()}
	}
	if request.Protocol == candidate.Upstream.Protocol {
		return p.Forward(w, r, c, candidate, body)
	}
	return p.ForwardCross(r, candidate, body, source, output)
}

func (request Request) bodyFor(candidate route.Candidate) ([]byte, EventReader, error) {
	if request.Protocol == candidate.Upstream.Protocol {
		if request.Protocol == protocol.ProtocolChat {
			body, err := chat.Rewrite(request.Raw, candidate.Model)
			return body, nil, err
		}
		body, err := responses.Rewrite(request.Raw, candidate.Model)
		return body, nil, err
	}
	irRequest := request.IR
	irRequest.Model = candidate.Model
	irRequest.Stream = true
	if candidate.Upstream.Protocol == protocol.ProtocolResponses {
		body, err := responses.Build(irRequest)
		return body, responses.EventReader{}, err
	}
	body, err := chat.Build(irRequest)
	return body, chat.EventReader{}, err
}
