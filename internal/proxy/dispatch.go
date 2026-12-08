package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/observe"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/protocol/chat"
	"github.com/tsukisic/capgate/internal/protocol/ir"
	"github.com/tsukisic/capgate/internal/protocol/responses"
	"github.com/tsukisic/capgate/internal/protocol/sse"
	"github.com/tsukisic/capgate/internal/route"
)

// Request holds the validated client request, unchanged between candidates.
type Request struct {
	Protocol protocol.Protocol
	Raw      []byte
	IR       ir.Request
	Custom   map[string]bool
	Rerank   RerankLimits
}

type candidateResult struct {
	call.Outcome
	failure   protocol.StreamFailureWriter
	errorCode gatewayErrorCode
}

const maxAttempts = 3

type gatewayErrorCode string

const (
	gatewayErrorUpstreamCapacity     gatewayErrorCode = "upstream_capacity"
	gatewayErrorAdmissionUnavailable gatewayErrorCode = "admission_unavailable"
)

// DispatchCandidates tries candidates in order within the attempt limit.
// Once headers and body reach the client, it stops switching candidates.
func (p *Proxy) DispatchCandidates(w http.ResponseWriter, r *http.Request, c call.Call, candidates []route.Candidate, request Request) call.Outcome {
	var attempts []call.Attempt
	var result candidateResult
	var delivery *bufferedResponse
	var last route.Candidate
	for _, candidate := range candidates {
		if len(attempts) >= maxAttempts {
			break
		}
		if r.Context().Err() != nil {
			break
		}
		// Acquire a slot before preparing an upstream attempt.
		leaseCtx, release, acquired, err := p.acquireUpstream(r.Context(), candidate.Upstream.ID)
		if err != nil {
			// Fail-closed when distributed admission backend is unavailable.
			delivery = newBufferedResponse(w)
			result = candidateResult{
				Status:       call.StatusUpstreamError,
				ErrorMessage: string(gatewayErrorAdmissionUnavailable),
				EndedAt:      time.Now(),
				errorCode:    gatewayErrorAdmissionUnavailable,
			}
			break
		}
		if !acquired {
			continue
		}
		delivery = newBufferedResponse(w)
		last = candidate
		var leaseLost bool
		result = func() candidateResult {
			defer release()
			res := p.dispatchCandidate(delivery, r.WithContext(leaseCtx), c, candidate, request)
			leaseLost = errors.Is(context.Cause(leaseCtx), call.ErrLeaseLost)
			return res
		}()
		attempts = append(attempts, result.Attempts...)
		if p.attemptObserver != nil {
			for _, attempt := range result.Attempts {
				p.attemptObserver(r.Context(), c.Capability, attempt)
			}
		}
		if leaseLost || !continueCandidates(result.Outcome, delivery.phase == deliveryCommitted) {
			break
		}
	}
	if delivery == nil {
		ctx := r.Context()
		err := ctx.Err()
		result.EndedAt = time.Now()
		switch {
		case err == nil:
			result.Status = call.StatusRejected
			result.errorCode = gatewayErrorUpstreamCapacity
			result.ErrorMessage = string(gatewayErrorUpstreamCapacity)
		case errors.Is(context.Cause(ctx), call.ErrShutdown):
			result.Status = call.StatusGatewayShutdown
		case errors.Is(context.Cause(ctx), call.ErrLeaseLost):
			result.Status = call.StatusUpstreamError
			result.ErrorMessage = call.ErrLeaseLost.Error()
		case errors.Is(err, context.DeadlineExceeded):
			result.Status = call.StatusRequestTimeout
		default:
			result.Status = call.StatusClientCanceled
			return result.Outcome
		}
		delivery = newBufferedResponse(w)
	}
	if !clientGone(r.Context()) {
		shutdown := errors.Is(context.Cause(r.Context()), call.ErrShutdown)
		if err := finishDelivery(w, delivery, c, request, last, result, shutdown); err != nil {
			result.Status = call.StatusClientWriteError
			if len(attempts) > 0 {
				attempts[len(attempts)-1].Status = call.StatusClientWriteError
			}
		}
	}
	result.Attempts = attempts
	// Only the delivered candidate keeps its references; output of a discarded
	// fallback candidate is dropped together with that candidate's extractor.
	if delivery.phase != deliveryCommitted && result.Status != call.StatusSucceeded {
		result.Citations = nil
	}
	return result.Outcome
}

// clientGone reports that the client itself canceled the request. A request deadline,
// gateway shutdown, or lease loss also cancels the context, but the client can still
// receive the final error or stream error frame.
func clientGone(ctx context.Context) bool {
	if !errors.Is(ctx.Err(), context.Canceled) {
		return false
	}
	cause := context.Cause(ctx)
	return !errors.Is(cause, call.ErrShutdown) && !errors.Is(cause, call.ErrLeaseLost)
}

// continueCandidates applies the attempt classification before discarding private output.
func continueCandidates(out call.Outcome, committed bool) bool {
	if committed {
		return false
	}
	if out.Status == call.StatusSucceeded {
		return false
	}
	if len(out.Attempts) == 0 {
		return false
	}
	// Retryable owns HTTP, content, cancellation, deadline and configuration rules.
	return out.Attempts[len(out.Attempts)-1].Retryable()
}

// finishDelivery is the sole client error boundary. Failed private output is discarded.
func finishDelivery(w http.ResponseWriter, delivery *bufferedResponse, c call.Call, request Request, candidate route.Candidate, result candidateResult, shutdown bool) error {
	out := result.Outcome
	if delivery.phase == deliveryCommitted {
		if c.Stream && out.Status != call.StatusSucceeded && out.Status != call.StatusClientWriteError && result.failure != nil {
			return result.failure.WriteFailure(streamFailureCode(out, shutdown), streamFailureMessage(out, shutdown))
		}
		return nil
	}
	if out.Status == call.StatusSucceeded {
		return delivery.commit()
	}
	status, code := http.StatusBadGateway, "upstream_error"
	if len(out.Attempts) > 0 {
		attempt := out.Attempts[len(out.Attempts)-1]
		upstreamRejected := attempt.HTTPStatus >= 300
		// Same protocol: the private output already holds the upstream error body verbatim.
		if upstreamRejected && request.Protocol == candidate.Upstream.Protocol {
			return delivery.commit()
		}
		// Cross protocol: keep the upstream status code with its error message in the client format.
		if upstreamRejected {
			status = attempt.HTTPStatus
		}
	} else {
		switch out.Status {
		case call.StatusRequestTimeout:
			status, code = http.StatusGatewayTimeout, string(protocol.StreamErrorTimeout)
		case call.StatusGatewayShutdown:
			status, code = http.StatusServiceUnavailable, string(protocol.StreamErrorShutdown)
		}
	}
	message := out.ErrorMessage
	if message == "" {
		message = string(out.Status)
	}
	if result.errorCode == gatewayErrorAdmissionUnavailable {
		status, code = http.StatusServiceUnavailable, string(gatewayErrorAdmissionUnavailable)
	}
	if out.Status == call.StatusRejected {
		status, code = http.StatusBadRequest, "invalid_request"
		if result.errorCode == gatewayErrorUpstreamCapacity {
			status, code = http.StatusTooManyRequests, string(gatewayErrorUpstreamCapacity)
		}
	}
	response := newBufferedResponse(w)
	protocol.WriteError(response, status, code, message)
	return response.commit()
}

// dispatchCandidate builds the upstream request and selects passthrough or conversion.
func (p *Proxy) dispatchCandidate(delivery *bufferedResponse, r *http.Request, c call.Call, candidate route.Candidate, request Request) candidateResult {
	body, source, err := request.bodyFor(candidate)
	if err != nil {
		return candidateResult{Status: call.StatusRejected, ErrorMessage: err.Error(), EndedAt: time.Now()}
	}
	if request.Protocol == protocol.ProtocolRerank {
		return candidateResult{Outcome: p.forwardRerank(delivery, r, candidate, body, request.Rerank)}
	}
	if request.Protocol == candidate.Upstream.Protocol {
		var failure protocol.StreamFailureWriter
		var observeFrame func(sse.Frame)
		switch c.Protocol {
		case protocol.ProtocolChat:
			failure = chat.NewFailureWriter(delivery)
		case protocol.ProtocolResponses:
			responseFailure := responses.NewFailureWriter(delivery, c.ID, c.Capability, c.StartedAt.Unix())
			failure = responseFailure
			observeFrame = responseFailure.ObserveFrame
		}
		out := p.forwardSameProtocol(delivery, r, c, candidate, body, observeFrame, observe.NewCitationExtractor())
		return candidateResult{Outcome: out, failure: failure}
	}
	var output interface {
		clientOutput
		protocol.StreamFailureWriter
	}
	if c.Protocol == protocol.ProtocolChat {
		output = chat.NewOutput(delivery, c.Stream, c.ID, c.Capability, c.StartedAt.Unix())
	} else {
		output = responses.NewOutput(delivery, c.Stream, c.ID, c.Capability, c.StartedAt.Unix(), request.Custom)
	}
	bufferedOutput := candidateOutput{clientOutput: output, delivery: delivery, stream: c.Stream}
	out := p.forwardCrossProtocol(r, candidate, body, source, c.Stream, bufferedOutput, observe.NewCitationExtractor())
	return candidateResult{Outcome: out, failure: output}
}

func (request Request) bodyFor(candidate route.Candidate) ([]byte, eventReader, error) {
	if request.Protocol == candidate.Upstream.Protocol {
		switch request.Protocol {
		case protocol.ProtocolEmbedding, protocol.ProtocolRerank:
			body, err := rewriteModel(request.Raw, candidate.Model)
			return body, nil, err
		case protocol.ProtocolChat:
			body, err := chat.Rewrite(request.Raw, candidate.Model)
			return body, nil, err
		default:
			body, err := responses.Rewrite(request.Raw, candidate.Model)
			return body, nil, err
		}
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

func rewriteModel(body []byte, model string) ([]byte, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return nil, err
	}
	fields["model"], _ = json.Marshal(model)
	return json.Marshal(fields)
}

func streamFailureCode(out call.Outcome, shutdown bool) protocol.StreamErrorCode {
	if shutdown {
		return protocol.StreamErrorShutdown
	}
	switch out.Status {
	case call.StatusUpstreamIdleTimeout, call.StatusRequestTimeout:
		return protocol.StreamErrorTimeout
	case call.StatusUpstreamError:
		return protocol.StreamErrorUpstream
	default:
		return protocol.StreamErrorBroken
	}
}

func streamFailureMessage(out call.Outcome, shutdown bool) string {
	if shutdown {
		return "gateway_shutdown"
	}
	if out.ErrorMessage != "" {
		return out.ErrorMessage
	}
	return string(out.Status)
}
