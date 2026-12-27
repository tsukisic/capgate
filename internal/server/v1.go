package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/capgate/internal/admission"
	"github.com/tsukisic/capgate/internal/affinity"
	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/consumerslots"
	"github.com/tsukisic/capgate/internal/entitlement"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/observe"
	"github.com/tsukisic/capgate/internal/pg"
	"github.com/tsukisic/capgate/internal/pricing"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/proxy"
	"github.com/tsukisic/capgate/internal/requestid"
	"github.com/tsukisic/capgate/internal/route"
)

const (
	maxRequestBytes             = 32 * 1024 * 1024
	defaultMaxOutputTokens      = 4096
	autoCrossTurnTokenThreshold = 1024
)

type V1 struct {
	log        *slog.Logger
	routes     *route.Router
	forwarder  *proxy.Proxy
	accounting *ledger.Ledger
	observer   *observe.Recorder
	affinity   *affinity.Store
	metrics    *metrics.Metrics
	slots      consumerslots.ConsumerSlots
	admission  *admission.Admission
	rpmLimiter *RPMLimiter
}

func NewV1(log *slog.Logger, routes *route.Router, forwarder *proxy.Proxy, accounting *ledger.Ledger) *V1 {
	if forwarder != nil && routes != nil {
		forwarder.WithAttemptObserver(routes.ObserveAttempt)
	}
	return &V1{log: log, routes: routes, forwarder: forwarder, accounting: accounting}
}

func (v *V1) WithConsumerSlots(slots consumerslots.ConsumerSlots) *V1 {
	v.slots = slots
	return v
}

func (v *V1) WithAdmission(admitter *admission.Admission) *V1 {
	v.admission = admitter
	return v
}

// WithRPMLimiter attaches the in-process per-consumer RPM fast-reject limiter.
func (v *V1) WithRPMLimiter(l *RPMLimiter) *V1 {
	v.rpmLimiter = l
	return v
}

// WithObserver attaches the best-effort side-channel observation recorder.
func (v *V1) WithObserver(recorder *observe.Recorder) *V1 {
	v.observer = recorder
	return v
}

// WithAffinity attaches the soft prompt-cache affinity store.
func (v *V1) WithAffinity(store *affinity.Store) *V1 {
	v.affinity = store
	return v
}

// WithMetrics attaches bounded-cardinality Prometheus instrumentation.
func (v *V1) WithMetrics(m *metrics.Metrics) *V1 {
	v.metrics = m
	return v
}

func (v *V1) Register(r *gin.RouterGroup) {
	r.Use(v.attributeCaller)
	v.registerModels(r)
	v.registerChat(r)
	v.registerResponses(r)
	v.registerEmbeddings(r)
	v.registerRerank(r)
}

type v1Model struct {
	ID              string   `json:"id"`
	Object          string   `json:"object"`
	OwnedBy         string   `json:"owned_by"`
	Kind            string   `json:"kind"`
	NativeEndpoints []string `json:"native_endpoints"`
	DisplayName     string   `json:"display_name,omitempty"`
	ContextWindow   int      `json:"context_window,omitempty"`
	MaxOutputTokens int      `json:"max_output_tokens,omitempty"`
	ReasoningLevels []string `json:"reasoning_levels,omitempty"`
}

func nativeEndpointsFor(cap route.Capability) []string {
	switch cap.Kind {
	case config.CapabilityEmbedding:
		return []string{"/v1/embeddings"}
	case config.CapabilityRerank:
		return []string{"/v1/rerank"}
	default:
		if len(cap.Candidates) > 0 && cap.Candidates[0].Upstream.Protocol == protocol.ProtocolResponses {
			return []string{"/v1/responses", "/v1/chat/completions"}
		}
		return []string{"/v1/chat/completions", "/v1/responses"}
	}
}

func (v *V1) registerModels(r *gin.RouterGroup) {
	r.GET("/models", func(c *gin.Context) {
		access := entitlement.FromContext(c.Request.Context())
		models := make([]v1Model, 0)
		for _, name := range v.routes.Names() {
			if access != nil && !access.AllowsCapability(name) {
				continue
			}
			cap, ok := v.routes.Lookup(name)
			if !ok {
				continue
			}
			item := v1Model{
				ID:              name,
				Object:          "model",
				OwnedBy:         "capgate",
				Kind:            string(cap.Kind),
				NativeEndpoints: nativeEndpointsFor(cap),
			}
			if cap.Metadata != nil {
				item.DisplayName = cap.Metadata.DisplayName
				item.ContextWindow = cap.Metadata.ContextWindow
				item.MaxOutputTokens = cap.Metadata.MaxOutputTokens
				item.ReasoningLevels = cap.Metadata.ReasoningLevels
			}
			models = append(models, item)
		}
		c.JSON(http.StatusOK, gin.H{"object": "list", "data": models})
	})
}

func (v *V1) handleCall(parse func([]byte) (proxy.Request, string, error)) gin.HandlerFunc {
	return func(c *gin.Context) {
		body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, maxRequestBytes))
		if err != nil {
			status, code := http.StatusBadRequest, "invalid_request"
			if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
				status, code = http.StatusRequestEntityTooLarge, "request_too_large"
			}
			protocol.WriteError(c.Writer, status, code, err.Error())
			return
		}
		request, code, err := parse(body)
		if err != nil {
			protocol.WriteError(c.Writer, http.StatusBadRequest, code, err.Error())
			return
		}
		capability, ok := v.routes.Lookup(request.IR.Model)
		if !ok {
			protocol.WriteError(c.Writer, http.StatusNotFound, "model_not_found", "model_not_found")
			return
		}
		ctx := c.Request.Context()
		access := entitlement.FromContext(ctx)
		if access != nil && !access.AllowsCapability(request.IR.Model) {
			protocol.WriteError(c.Writer, http.StatusForbidden, "forbidden", "capability is not allowed by the consumer plan")
			return
		}
		if kind := config.KindForProtocol(request.Protocol); capability.Kind != kind {
			message := fmt.Sprintf("capability %q has kind %q, this endpoint requires %q", request.IR.Model, capability.Kind, kind)
			protocol.WriteError(c.Writer, http.StatusBadRequest, "capability_kind_mismatch", message)
			return
		}
		principal := identity.FromContext(ctx)
		// Reject rate-limited tenants before any ledger write, Redis lease, or
		// consumer-slot acquisition. Delegated service callbacks have already
		// been rebound to the effective consumer by verifyServiceDelegation, so
		// they share that consumer's bucket.
		if v.rpmLimiter != nil {
			allowed, retryAfter := v.rpmLimiter.Allow(principal.ConsumerID)
			if !allowed {
				if retryAfter < 1 {
					retryAfter = 1
				}
				c.Header("Retry-After", strconv.Itoa(retryAfter))
				if v.metrics != nil {
					v.metrics.IncAdmission("rpm_exceeded")
				}
				protocol.WriteError(c.Writer, http.StatusTooManyRequests, "rpm_exceeded", "requests per minute limit exceeded")
				return
			}
		}
		if v.admission != nil && access != nil {
			v.handleAdmittedCall(c, body, request, capability, access)
			return
		}
		if access != nil && v.slots != nil {
			release, ok := v.slots.TryAcquire(ctx, access.SlotKey, access.SlotLimit)
			if !ok {
				c.Header("Retry-After", "1")
				protocol.WriteError(c.Writer, http.StatusTooManyRequests, "consumer_concurrency", "consumer concurrency limit exceeded")
				return
			}
			defer release()
		}
		price := capability.Price
		traceID := resolveTraceID(c.Request)
		invocation := call.Call{
			ID: requestid.FromContext(ctx), Protocol: request.Protocol,
			Capability: request.IR.Model, Stream: request.IR.Stream, StartedAt: time.Now(),
		}
		if err := v.accounting.Start(ctx, invocation, principal, c.GetHeader("X-Client"), traceID); err != nil {
			v.log.Error("ledger start", "request_id", invocation.ID, "error", err)
			protocol.WriteError(c.Writer, http.StatusServiceUnavailable, "ledger_unavailable", "ledger_unavailable")
			return
		}
		aff := v.resolveAffinity(ctx, principal, request, capability, traceID)
		outcome := v.forwarder.DispatchCandidates(c.Writer, c.Request, invocation, aff.candidates, request)
		v.completeCall(ctx, principal, invocation, outcome, price, aff, request.IR.InToolLoop())
		v.logCall(ctx, invocation, outcome)
	}
}

func (v *V1) handleAdmittedCall(c *gin.Context, body []byte, request proxy.Request, capability route.Capability, access *entitlement.Snapshot) {
	ctx := c.Request.Context()
	principal := identity.FromContext(ctx)
	traceID := resolveTraceID(c.Request)
	price := capability.Price

	inputEst := int64(len(body)) / 3
	var maxOutputTokens int64
	if request.Protocol == protocol.ProtocolChat || request.Protocol == protocol.ProtocolResponses {
		inputEst = request.IR.EstimateInputTokensWithRaw(int64(len(body)))
		if request.IR.MaxTokens > 0 {
			maxOutputTokens = int64(request.IR.MaxTokens)
		} else {
			maxOutputTokens = defaultMaxOutputTokens
			if access.Plan.EnforceBalance {
				if err := applyDefaultMaxTokens(&request, defaultMaxOutputTokens); err != nil {
					protocol.WriteError(c.Writer, http.StatusBadRequest, "invalid_request", err.Error())
					return
				}
			}
		}
	}
	if inputEst < 0 || maxOutputTokens < 0 || inputEst > pricing.MaxSafeAmount || maxOutputTokens > pricing.MaxSafeAmount-inputEst {
		protocol.WriteError(c.Writer, http.StatusBadRequest, "invalid_request", "estimated tokens exceed safe limit")
		return
	}
	estTokens := inputEst + maxOutputTokens
	reserveAmount, err := price.EstimateReserve(inputEst, maxOutputTokens)
	if err != nil {
		protocol.WriteError(c.Writer, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}

	var tpm int64
	if access.Plan.TPM != nil && *access.Plan.TPM > 0 {
		tpm = int64(*access.Plan.TPM)
	}
	delegated := principal.Kind == identity.KindService && principal.ParentRequestID != nil

	invocation := call.Call{
		ID:             requestid.FromContext(ctx),
		Protocol:       request.Protocol,
		Capability:     request.IR.Model,
		Stream:         request.IR.Stream,
		ReservedAmount: reserveAmount,
		StartedAt:      time.Now(),
	}
	if err := v.accounting.StartAdmitting(ctx, invocation, principal, c.GetHeader("X-Client"), traceID); err != nil {
		v.log.Error("ledger start admitting", "request_id", invocation.ID, "error", err)
		protocol.WriteError(c.Writer, http.StatusServiceUnavailable, "ledger_unavailable", "ledger_unavailable")
		return
	}

	admitRes, lease, err := v.admission.Admit(ctx, admission.Request{
		RequestID:      invocation.ID,
		ConsumerID:     principal.ConsumerID,
		SlotKey:        access.SlotKey,
		SlotLimit:      access.SlotLimit,
		Delegated:      delegated,
		TPM:            tpm,
		EstTokens:      estTokens,
		ReserveAmount:  reserveAmount,
		EnforceBalance: access.Plan.EnforceBalance,
	})
	if err != nil {
		v.log.Error("redis admission failed", "request_id", invocation.ID, "error", err)
		v.rejectAdmittingWithReleaseBestEffort(ctx, invocation.ID, "admission_unavailable")
		protocol.WriteError(c.Writer, http.StatusServiceUnavailable, "admission_unavailable", "admission service unavailable")
		return
	}
	if !admitRes.Allowed {
		v.rejectAdmittingBestEffort(ctx, invocation.ID, string(admitRes.Reason))
		switch admitRes.Reason {
		case admission.ReasonTPMExceeded:
			c.Header("Retry-After", strconv.Itoa(admitRes.RetryAfterSeconds()))
			protocol.WriteError(c.Writer, http.StatusTooManyRequests, "tpm_exceeded", "tokens per minute limit exceeded")
		case admission.ReasonInsufficientBalance:
			protocol.WriteError(c.Writer, http.StatusPaymentRequired, "insufficient_balance", "insufficient wallet balance")
		case admission.ReasonAlreadySettled:
			protocol.WriteError(c.Writer, http.StatusServiceUnavailable, "admission_unavailable", "request admission expired before dispatch")
		default:
			c.Header("Retry-After", "1")
			protocol.WriteError(c.Writer, http.StatusTooManyRequests, "consumer_concurrency", "consumer concurrency limit exceeded")
		}
		return
	}

	leaseCtx := lease.Context()
	won, promoteErr := v.accounting.PromoteToRunning(leaseCtx, invocation.ID)
	if promoteErr != nil || !won {
		lease.Release()
		cleanCtx, cleanCancel := pg.DetachedTimeout(ctx, ledger.WriteTimeout)
		canCancelRedis := promoteErr == nil
		if promoteErr != nil {
			if _, abortErr := v.accounting.AbortBeforeDispatchWithRelease(cleanCtx, invocation.ID, "promote_failed"); abortErr != nil {
				v.log.Warn("ledger abort before dispatch after promote failure", "request_id", invocation.ID, "error", abortErr)
			} else {
				canCancelRedis = true
			}
		}
		if canCancelRedis {
			if cancelErr := v.admission.CancelReservation(cleanCtx, principal.ConsumerID, invocation.ID, reserveAmount, tpm, estTokens); cancelErr != nil {
				v.log.Warn("cancel redis reservation after promote failure", "request_id", invocation.ID, "error", cancelErr)
			}
		}
		cleanCancel()
		if promoteErr != nil {
			v.log.Error("ledger promote to running", "request_id", invocation.ID, "error", promoteErr)
			protocol.WriteError(c.Writer, http.StatusServiceUnavailable, "ledger_unavailable", "ledger_unavailable")
		} else {
			protocol.WriteError(c.Writer, http.StatusServiceUnavailable, "admission_unavailable", "request admission expired before dispatch")
		}
		return
	}

	aff := v.resolveAffinity(leaseCtx, principal, request, capability, traceID)
	outcome := v.forwarder.DispatchCandidates(c.Writer, c.Request.WithContext(leaseCtx), invocation, aff.candidates, request)
	lease.Release()
	finishRes := v.completeCall(ctx, principal, invocation, outcome, price, aff, request.IR.InToolLoop())
	if finishRes.Won {
		var actualCost int64
		if finishRes.Cost != nil && *finishRes.Cost > 0 {
			actualCost = *finishRes.Cost
		}
		actualTokens := int64(-1)
		if outcome.Usage.Valid() {
			actualTokens = max(outcome.Usage.PromptTokens+outcome.Usage.CompletionTokens, outcome.Usage.TotalTokens)
		}
		completeCtx, completeCancel := pg.DetachedTimeout(ctx, ledger.WriteTimeout)
		if compErr := v.admission.Complete(completeCtx, admission.CompleteParams{
			ConsumerID:      principal.ConsumerID,
			RequestID:       invocation.ID,
			ReservedAmount:  reserveAmount,
			ActualCost:      actualCost,
			TPM:             tpm,
			EstimatedTokens: estTokens,
			ActualTokens:    actualTokens,
		}); compErr != nil {
			v.log.Warn("redis post-finish complete failed", "request_id", invocation.ID, "error", compErr)
		}
		completeCancel()
	}
	v.logCall(ctx, invocation, outcome)
}

type affinityLookup struct {
	candidates      []route.Candidate
	key             string
	mode            string
	strategy        string
	primary         route.Target
	inToolLoop      bool
	preferred       affinity.Target
	hasPreferred    bool
	observedVersion string
}

func (v *V1) completeCall(ctx context.Context, principal identity.Principal, invocation call.Call, outcome call.Outcome, price pricing.Snapshot, aff affinityLookup, inToolLoop bool) ledger.FinishResult {
	affinityHit := v.finishAffinity(ctx, principal, invocation, outcome, aff)
	v.recordCallMetrics(invocation, outcome)
	finishRes, err := v.accounting.FinishWithResult(invocation, outcome, price)
	if err != nil {
		v.log.Error("ledger finish", "request_id", invocation.ID, "error", err)
	}
	v.observeTurn(ctx, invocation, outcome, affinityHit, inToolLoop)
	return finishRes
}

func (v *V1) logCall(ctx context.Context, invocation call.Call, outcome call.Outcome) {
	v.log.InfoContext(context.WithoutCancel(ctx), "call", "request_id", invocation.ID, "capability", invocation.Capability, "status", outcome.RequestStatus())
}

// observeTurn records the delivered candidate of a chat or responses turn. It
// runs after the ledger terminal write and never changes the request result.
func (v *V1) observeTurn(ctx context.Context, invocation call.Call, outcome call.Outcome, affinityHit, inToolLoop bool) {
	if v.observer == nil {
		return
	}
	switch invocation.Protocol {
	case protocol.ProtocolChat, protocol.ProtocolResponses:
	default:
		return
	}
	switch outcome.RequestStatus() {
	case call.RequestOK, call.RequestBrokenAfterOutput:
	default:
		return
	}
	payload := observe.TurnPayload{
		AffinityHit: affinityHit,
		InToolLoop:  inToolLoop,
		Citations:   outcome.Citations,
	}
	if last := len(outcome.Attempts) - 1; last >= 0 {
		payload.Upstream = outcome.Attempts[last].Upstream
		payload.Model = outcome.Attempts[last].Model
	}
	v.observer.Record(ctx, invocation.ID, observe.KindLLMTurn, payload)
}

func (v *V1) resolveAffinity(ctx context.Context, principal identity.Principal, request proxy.Request, capability route.Capability, traceID string) affinityLookup {
	mode := capability.Routing.EffectiveAffinity()
	strategy := capability.Routing.EffectiveStrategy()
	inToolLoop := request.IR.InToolLoop()
	res := affinityLookup{
		candidates: capability.Candidates,
		mode:       mode,
		strategy:   strategy,
		inToolLoop: inToolLoop,
	}
	if len(capability.Candidates) > 0 {
		res.primary = route.Target{
			Upstream: capability.Candidates[0].Upstream.ID,
			Model:    capability.Candidates[0].Model,
		}
	}
	if len(capability.Candidates) <= 1 {
		if planned, _ := v.routes.Plan(ctx, request.IR.Model, route.Target{}, false); len(planned) > 0 {
			res.candidates = planned
		}
		return res
	}
	isChat := request.Protocol == protocol.ProtocolChat || request.Protocol == protocol.ProtocolResponses

	var preferred route.Target
	var hasPreferred bool
	if isChat && v.affinity != nil && mode != config.AffinityOff {
		key := affinity.KeyFunc(request.IR.PromptCacheKey, traceID, request.IR.AffinityFingerprint)
		if key != "" {
			res.key = key
			useLookup := mode != config.AffinityWithinTurn || inToolLoop
			if useLookup {
				if target, version, ok := v.affinity.LookupVersioned(ctx, principal.ConsumerID, request.IR.Model, key); ok {
					res.observedVersion = version
					eligible := true
					if !inToolLoop {
						if mode == config.AffinityAuto && !target.CrossTurnEligible {
							eligible = false
						}
						if eligible && mode == config.AffinityAuto && target.StoodIn && strategy == config.RouteOrdered {
							if v.routes.UpstreamCooldownRemaining(ctx, request.IR.Model, res.primary.Upstream) == 0 {
								eligible = false
							}
						}
					}
					if eligible {
						preferred = route.Target{Upstream: target.Upstream, Model: target.Model}
						hasPreferred = true
					}
				}
			}
		}
	}

	planned, matched := v.routes.Plan(ctx, request.IR.Model, preferred, hasPreferred)
	if len(planned) > 0 {
		res.candidates = planned
	}
	if matched {
		res.preferred = affinity.Target{Upstream: preferred.Upstream, Model: preferred.Model}
		res.hasPreferred = true
	}
	return res
}

func crossTurnCacheEligible(u *call.Usage) bool {
	if u == nil {
		return false
	}
	if u.PromptTokens >= autoCrossTurnTokenThreshold {
		return true
	}
	return u.CachedTokens != nil && *u.CachedTokens >= autoCrossTurnTokenThreshold
}

func (v *V1) finishAffinity(ctx context.Context, principal identity.Principal, invocation call.Call, outcome call.Outcome, aff affinityLookup) bool {
	if v.affinity == nil || aff.key == "" || len(outcome.Attempts) == 0 {
		return false
	}
	last := outcome.Attempts[len(outcome.Attempts)-1]
	status := outcome.RequestStatus()
	delivered := status == call.RequestOK || status == call.RequestBrokenAfterOutput
	hit := aff.hasPreferred && delivered && last.Upstream == aff.preferred.Upstream && last.Model == aff.preferred.Model
	stoodIn := aff.strategy == config.RouteOrdered && (last.Upstream != aff.primary.Upstream || last.Model != aff.primary.Model)
	if status != call.RequestOK {
		// Preserve within-turn tool-loop pinning when a committed stream delivered a
		// tool call and broke before the terminal frame, without promoting cross-turn eligibility.
		if status == call.RequestBrokenAfterOutput && last.HasToolCall && aff.mode != config.AffinityOff {
			v.affinity.Remember(ctx, principal.ConsumerID, invocation.Capability, aff.key, affinity.Target{
				Upstream:          last.Upstream,
				Model:             last.Model,
				CrossTurnEligible: false,
				StoodIn:           stoodIn,
			})
		}
		return hit
	}
	switch aff.mode {
	case config.AffinityOff:
		return hit
	case config.AffinitySession:
		v.affinity.Remember(ctx, principal.ConsumerID, invocation.Capability, aff.key, affinity.Target{
			Upstream:          last.Upstream,
			Model:             last.Model,
			CrossTurnEligible: true,
			StoodIn:           stoodIn,
		})
	case config.AffinityWithinTurn:
		v.affinity.Remember(ctx, principal.ConsumerID, invocation.Capability, aff.key, affinity.Target{
			Upstream:          last.Upstream,
			Model:             last.Model,
			CrossTurnEligible: false,
			StoodIn:           stoodIn,
		})
	default:
		cacheWorthy := crossTurnCacheEligible(outcome.Usage)
		if last.HasToolCall || aff.inToolLoop {
			v.affinity.Remember(ctx, principal.ConsumerID, invocation.Capability, aff.key, affinity.Target{
				Upstream:          last.Upstream,
				Model:             last.Model,
				CrossTurnEligible: cacheWorthy,
				StoodIn:           stoodIn,
			})
		} else if cacheWorthy {
			v.affinity.Remember(ctx, principal.ConsumerID, invocation.Capability, aff.key, affinity.Target{
				Upstream:          last.Upstream,
				Model:             last.Model,
				CrossTurnEligible: true,
				StoodIn:           stoodIn,
			})
		} else if aff.observedVersion != "" {
			v.affinity.ForgetIfMatch(ctx, principal.ConsumerID, invocation.Capability, aff.key, aff.observedVersion)
		}
	}
	return hit
}

func (v *V1) recordCallMetrics(invocation call.Call, outcome call.Outcome) {
	if v.metrics == nil {
		return
	}
	for _, attempt := range outcome.Attempts {
		_, attemptOutcome, _ := attempt.Terminal()
		v.metrics.IncUpstreamAttempt(attempt.Upstream, string(attemptOutcome))
	}
	if outcome.FirstOutputAt != nil {
		v.metrics.ObserveFirstOutput(invocation.Capability, outcome.FirstOutputAt.Sub(invocation.StartedAt))
	}
}

func (v *V1) rejectAdmittingBestEffort(ctx context.Context, id, reason string) {
	rejCtx, cancel := pg.DetachedTimeout(ctx, ledger.WriteTimeout)
	defer cancel()
	if _, err := v.accounting.RejectAdmitting(rejCtx, id, reason); err != nil {
		v.log.Warn("ledger reject admitting", "request_id", id, "reason", reason, "error", err)
	}
}

func (v *V1) rejectAdmittingWithReleaseBestEffort(ctx context.Context, id, reason string) {
	rejCtx, cancel := pg.DetachedTimeout(ctx, ledger.WriteTimeout)
	defer cancel()
	if _, err := v.accounting.RejectAdmittingWithRelease(rejCtx, id, reason); err != nil {
		v.log.Warn("ledger reject admitting with release", "request_id", id, "reason", reason, "error", err)
	}
}

func applyDefaultMaxTokens(req *proxy.Request, limit int) error {
	req.IR.MaxTokens = limit
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(req.Raw, &fields); err != nil {
		return err
	}
	encoded, err := json.Marshal(limit)
	if err != nil {
		return err
	}
	switch req.Protocol {
	case protocol.ProtocolChat:
		fields["max_tokens"] = encoded
	case protocol.ProtocolResponses:
		fields["max_output_tokens"] = encoded
	default:
		return nil
	}
	raw, err := json.Marshal(fields)
	if err != nil {
		return err
	}
	req.Raw = raw
	return nil
}
