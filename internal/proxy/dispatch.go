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

// DispatchCandidates owns ordering, attempt limits and the client commit boundary.
func (p *Proxy) DispatchCandidates(w http.ResponseWriter, r *http.Request, c call.Call, candidates []route.Candidate, request Request) call.Outcome {
	var attempts []call.Attempt
	var out call.Outcome
	for i, candidate := range candidates {
		if i == 3 || r.Context().Err() != nil {
			break
		}
		delivery := newBufferedResponse(w)
		out = p.Dispatch(delivery, r, c, candidate, request)
		if out.Status != call.StatusSucceeded && delivery.phase == deliveryPending && request.Protocol == candidate.Upstream.Protocol && (len(out.Attempts) == 0 || out.Attempts[0].HTTPStatus < 300) {
			delivery = newBufferedResponse(w)
			if c.Protocol == protocol.ProtocolChat {
				chat.WriteError(delivery, 502, "upstream_error", string(out.Status))
			} else {
				responses.WriteError(delivery, 502, "upstream_error", string(out.Status))
			}
		}
		attempts = append(attempts, out.Attempts...)
		retry := len(out.Attempts) > 0 && out.Attempts[0].Retryable()
		if delivery.phase == deliveryCommitted || !retry || i+1 == len(candidates) || i == 2 || r.Context().Err() != nil {
			if r.Context().Err() == nil {
				if err := delivery.commit(); err != nil {
					out.Status = call.StatusClientWriteError
					if len(attempts) > 0 {
						attempts[len(attempts)-1].Status = call.StatusClientWriteError
					}
				}
			}
			break
		}
	}
	out.Attempts = attempts
	return out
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
	if delivery, ok := w.(*bufferedResponse); ok {
		output = candidateOutput{ClientOutput: output, delivery: delivery, stream: c.Stream}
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
