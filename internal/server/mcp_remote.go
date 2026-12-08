package server

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/tsukisic/capgate/internal/admission"
	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/consumerslots"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/mcproxy"
	"github.com/tsukisic/capgate/internal/observe"
	"github.com/tsukisic/capgate/internal/pg"
	"github.com/tsukisic/capgate/internal/pricing"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/requestid"
)

func isBuiltinKBTool(name string) bool {
	switch name {
	case searchKnowledge, grepKnowledge, readDocument, listKnowledge, saveKnowledge, getJobStatus:
		return true
	default:
		return false
	}
}

func (tools knowledgeTools) allowsRemote(qualifiedName string) bool {
	if tools.access == nil {
		return true
	}
	return tools.access.AllowsCapability(qualifiedName)
}

func (tools knowledgeTools) consumerMayUseRemoteTools() bool {
	if tools.mcpManager == nil || !tools.mcpManager.HasUpstreams() {
		return false
	}
	if tools.access == nil {
		return true
	}
	for capName := range tools.access.Plan.Capabilities {
		upstreamID, _, ok := mcproxy.SplitQualifiedName(capName)
		if !ok {
			continue
		}
		if _, configured := tools.mcpManager.LookupUpstream(upstreamID); configured && tools.access.AllowsCapability(capName) {
			return true
		}
	}
	return false
}

func (tools knowledgeTools) authorizedRemoteTools(ctx context.Context) []mcproxy.ToolSpec {
	if !tools.consumerMayUseRemoteTools() {
		return nil
	}
	all := tools.mcpManager.ListTools(ctx)
	if len(all) == 0 {
		return nil
	}
	if tools.access == nil {
		return all
	}
	allowed := make([]mcproxy.ToolSpec, 0, len(all))
	for _, spec := range all {
		if tools.access.AllowsCapability(spec.QualifiedName) {
			allowed = append(allowed, spec)
		}
	}
	return allowed
}

func (tools knowledgeTools) executeRemoteTool(
	ctx context.Context,
	r *http.Request,
	firstCall *atomic.Bool,
	qualifiedName string,
	rawArgs json.RawMessage,
) *mcp.CallToolResult {
	upstreamID, remoteTool, ok := mcproxy.SplitQualifiedName(qualifiedName)
	if !ok {
		return toolRejection("invalid remote tool name; expected <upstream_id>__<tool>")
	}
	// Check consumer plan allowlist before revealing whether the upstream exists.
	if !tools.allowsRemote(qualifiedName) {
		return toolRejection("remote tool is not allowed by the consumer plan")
	}
	if tools.mcpManager == nil {
		return toolRejection("remote MCP upstreams are not configured")
	}
	price, configured := tools.mcpManager.LookupUpstream(upstreamID)
	if !configured {
		return toolRejection("remote MCP upstream is not configured")
	}
	args, err := normalizeObjectArguments(rawArgs, false)
	if err != nil {
		return toolRejection(err.Error())
	}

	principal := identity.FromContext(r.Context())
	id := requestid.FromContext(r.Context())
	if !firstCall.CompareAndSwap(false, true) {
		id = rand.Text()
	}
	traceID := resolveTraceID(r)
	toolCallID := rand.Text()
	startedAt := time.Now()

	if tools.admitter != nil && tools.access != nil && tools.accounting != nil {
		return tools.executeAdmittedRemoteTool(ctx, r, principal, id, toolCallID, traceID, startedAt, qualifiedName, upstreamID, remoteTool, args, price)
	}

	execCtx := ctx
	var releaseSlot func()
	if tools.access != nil && tools.slots != nil {
		leaseCtx, release, acquired, slotErr := consumerslots.Acquire(ctx, tools.slots, tools.access.SlotKey, tools.access.SlotLimit, "consumer")
		if slotErr != nil {
			return toolRejection("admission_unavailable: admission service is unavailable")
		}
		if !acquired {
			return toolRejection("consumer_concurrency: consumer concurrency limit exceeded")
		}
		execCtx = leaseCtx
		releaseSlot = release
	}

	invocation := call.Call{
		ID:         id,
		ToolCallID: toolCallID,
		Protocol:   protocol.ProtocolMCP,
		Capability: qualifiedName,
		StartedAt:  startedAt,
	}
	if tools.accounting != nil {
		startCtx, cancel := context.WithTimeout(execCtx, ledger.WriteTimeout)
		startErr := tools.accounting.StartTool(startCtx, invocation, principal, r.Header.Get("X-Client"), traceID)
		cancel()
		if startErr != nil {
			if releaseSlot != nil {
				releaseSlot()
			}
			tools.log.Error("ledger start remote tool", "request_id", id, "capability", qualifiedName, "error", startErr)
			return toolRejection("tool accounting is unavailable, retry shortly")
		}
	}

	callRes, callErr := tools.mcpManager.CallTool(execCtx, upstreamID, remoteTool, args, traceID)
	if releaseSlot != nil {
		releaseSlot()
	}

	attemptStatus, toolResult := classifyRemoteToolCall(ctx, upstreamID, remoteTool, callRes, callErr)
	outcome := buildRemoteToolOutcome(startedAt, upstreamID, remoteTool, callRes, attemptStatus)

	if tools.accounting != nil {
		if _, finishErr := tools.accounting.FinishWithResult(invocation, outcome, price); finishErr != nil {
			tools.log.Error("ledger finish remote tool", "request_id", id, "capability", qualifiedName, "error", finishErr)
		}
	}
	tools.recordRemoteToolTelemetry(ctx, id, toolCallID, upstreamID, remoteTool, startedAt, outcome)
	return toolResult
}

func (tools knowledgeTools) executeAdmittedRemoteTool(
	ctx context.Context,
	r *http.Request,
	principal identity.Principal,
	id, toolCallID, traceID string,
	startedAt time.Time,
	qualifiedName, upstreamID, remoteTool string,
	args json.RawMessage,
	price pricing.Snapshot,
) *mcp.CallToolResult {
	reserveAmount, err := price.EstimateReserve(0, 0)
	if err != nil {
		return toolRejection("invalid pricing configuration: " + err.Error())
	}

	invocation := call.Call{
		ID:             id,
		ToolCallID:     toolCallID,
		Protocol:       protocol.ProtocolMCP,
		Capability:     qualifiedName,
		ReservedAmount: reserveAmount,
		StartedAt:      startedAt,
	}
	startCtx, cancel := context.WithTimeout(ctx, ledger.WriteTimeout)
	startErr := tools.accounting.StartAdmitting(startCtx, invocation, principal, r.Header.Get("X-Client"), traceID)
	cancel()
	if startErr != nil {
		tools.log.Error("ledger start admitting remote tool", "request_id", id, "capability", qualifiedName, "error", startErr)
		return toolRejection("tool accounting is unavailable, retry shortly")
	}

	delegated := principal.Kind == identity.KindService && principal.ParentRequestID != nil
	admitRes, lease, admitErr := tools.admitter.Admit(ctx, admission.Request{
		RequestID:      invocation.ID,
		ConsumerID:     principal.ConsumerID,
		SlotKey:        tools.access.SlotKey,
		SlotLimit:      tools.access.SlotLimit,
		Delegated:      delegated,
		TPM:            0,
		EstTokens:      0,
		ReserveAmount:  reserveAmount,
		EnforceBalance: tools.access.Plan.EnforceBalance,
	})
	if admitErr != nil {
		tools.log.Error("redis admission failed for remote tool", "request_id", id, "capability", qualifiedName, "error", admitErr)
		tools.rejectAdmittingWithReleaseBestEffort(ctx, id, "admission_unavailable")
		return toolRejection("admission_unavailable: admission service is unavailable")
	}
	if !admitRes.Allowed {
		tools.rejectAdmittingBestEffort(ctx, id, string(admitRes.Reason))
		switch admitRes.Reason {
		case admission.ReasonInsufficientBalance:
			return toolRejection("insufficient_balance: insufficient wallet balance")
		case admission.ReasonAlreadySettled:
			return toolRejection("admission_unavailable: request admission expired before dispatch")
		default:
			return toolRejection("consumer_concurrency: consumer concurrency limit exceeded")
		}
	}

	leaseCtx := lease.Context()
	won, promoteErr := tools.accounting.PromoteToRunning(leaseCtx, id)
	if promoteErr != nil || !won {
		lease.Release()
		cleanCtx, cleanCancel := pg.DetachedTimeout(ctx, ledger.WriteTimeout)
		canCancelRedis := promoteErr == nil
		if promoteErr != nil {
			if _, abortErr := tools.accounting.AbortBeforeDispatchWithRelease(cleanCtx, id, "promote_failed"); abortErr != nil {
				tools.log.Warn("ledger abort before dispatch after promote failure", "request_id", id, "error", abortErr)
			} else {
				canCancelRedis = true
			}
		}
		if canCancelRedis {
			if cancelErr := tools.admitter.CancelReservation(cleanCtx, principal.ConsumerID, id, reserveAmount, 0, 0); cancelErr != nil {
				tools.log.Warn("cancel redis reservation after promote failure", "request_id", id, "error", cancelErr)
			}
		}
		cleanCancel()
		if promoteErr != nil {
			tools.log.Error("ledger promote remote tool to running", "request_id", id, "error", promoteErr)
			return toolRejection("tool accounting is unavailable, retry shortly")
		}
		return toolRejection("admission_unavailable: request admission expired before dispatch")
	}

	callRes, callErr := tools.mcpManager.CallTool(leaseCtx, upstreamID, remoteTool, args, traceID)
	lease.Release()

	attemptStatus, toolResult := classifyRemoteToolCall(ctx, upstreamID, remoteTool, callRes, callErr)
	outcome := buildRemoteToolOutcome(startedAt, upstreamID, remoteTool, callRes, attemptStatus)

	finishRes, finishErr := tools.accounting.FinishWithResult(invocation, outcome, price)
	if finishErr != nil {
		tools.log.Error("ledger finish remote tool", "request_id", id, "capability", qualifiedName, "error", finishErr)
	}
	if finishRes.Won {
		var actualCost int64
		if finishRes.Cost != nil && *finishRes.Cost > 0 {
			actualCost = *finishRes.Cost
		}
		completeCtx, completeCancel := pg.DetachedTimeout(ctx, ledger.WriteTimeout)
		if compErr := tools.admitter.Complete(completeCtx, admission.CompleteParams{
			ConsumerID:      principal.ConsumerID,
			RequestID:       id,
			ReservedAmount:  reserveAmount,
			ActualCost:      actualCost,
			TPM:             0,
			EstimatedTokens: 0,
			ActualTokens:    -1,
		}); compErr != nil {
			tools.log.Warn("redis post-finish complete failed for remote tool", "request_id", id, "error", compErr)
		}
		completeCancel()
	}

	tools.recordRemoteToolTelemetry(ctx, id, toolCallID, upstreamID, remoteTool, startedAt, outcome)
	return toolResult
}

func classifyRemoteToolCall(
	parentCtx context.Context,
	upstreamID, remoteTool string,
	res mcproxy.CallResult,
	callErr error,
) (call.Status, *mcp.CallToolResult) {
	if callErr != nil {
		var status call.Status
		switch {
		case parentCtx.Err() != nil:
			if errors.Is(parentCtx.Err(), context.DeadlineExceeded) {
				status = call.StatusRequestTimeout
			} else {
				status = call.StatusClientCanceled
			}
		case errors.Is(callErr, context.DeadlineExceeded):
			status = call.StatusRequestTimeout
		case errors.Is(callErr, mcproxy.ErrUpstreamKeyMissing):
			status = call.StatusUpstreamKeyMissing
		default:
			status = call.StatusUpstreamError
		}
		return status, toolRejection(formatRemoteToolError(upstreamID, remoteTool, callErr))
	}
	if res.Result == nil {
		return call.StatusUpstreamError, toolRejection(fmt.Sprintf("remote MCP tool %s__%s returned an empty result", upstreamID, remoteTool))
	}
	if res.Result.NeedsInput() || len(res.Result.InputRequests) > 0 {
		return call.StatusUpstreamError, toolRejection(fmt.Sprintf("remote MCP upstream %q requires interactive input, which is not supported", upstreamID))
	}
	if res.Result.IsError {
		return call.StatusUpstreamError, res.Result
	}
	return call.StatusSucceeded, res.Result
}

func formatRemoteToolError(upstreamID, remoteTool string, err error) string {
	qualified := upstreamID + "__" + remoteTool
	switch {
	case errors.Is(err, mcproxy.ErrStatefulUpstream):
		return fmt.Sprintf("remote MCP upstream %q requires a stateful session, which is not supported", upstreamID)
	case errors.Is(err, mcproxy.ErrResponseTooLarge):
		return fmt.Sprintf("remote MCP tool %q response exceeded max_response_bytes", qualified)
	case errors.Is(err, mcproxy.ErrUpstreamKeyMissing):
		return fmt.Sprintf("remote MCP upstream %q credentials are not configured", upstreamID)
	case errors.Is(err, mcproxy.ErrCrossOriginRedirect):
		return fmt.Sprintf("remote MCP upstream %q attempted a cross-origin redirect", upstreamID)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Sprintf("remote MCP tool %q timed out", qualified)
	case errors.Is(err, context.Canceled):
		return fmt.Sprintf("remote MCP tool %q was canceled", qualified)
	default:
		return fmt.Sprintf("remote MCP tool %q failed: %v", qualified, err)
	}
}

func buildRemoteToolOutcome(
	startedAt time.Time,
	upstreamID, remoteTool string,
	res mcproxy.CallResult,
	status call.Status,
) call.Outcome {
	attemptStart := res.StartedAt
	if attemptStart.IsZero() {
		attemptStart = startedAt
	}
	endedAt := res.EndedAt
	if endedAt.IsZero() {
		endedAt = time.Now()
	}
	return call.Outcome{
		Status:  status,
		EndedAt: endedAt,
		Attempts: []call.Attempt{{
			Upstream:   upstreamID,
			Model:      remoteTool,
			Protocol:   protocol.ProtocolMCP,
			StartedAt:  attemptStart,
			EndedAt:    endedAt,
			HTTPStatus: res.HTTPStatus,
			Status:     status,
		}},
	}
}

func (tools knowledgeTools) recordRemoteToolTelemetry(
	ctx context.Context,
	requestID, toolCallID, upstreamID, remoteTool string,
	startedAt time.Time,
	outcome call.Outcome,
) {
	reqStatus := string(outcome.RequestStatus())
	duration := max(outcome.EndedAt.Sub(startedAt), 0)
	tools.observer.Record(ctx, requestID, observe.KindMCPTool, &observe.MCPToolPayload{
		ToolCallID: toolCallID,
		Upstream:   upstreamID,
		Tool:       remoteTool,
		Status:     reqStatus,
		DurationMs: duration.Milliseconds(),
	})
	tools.metrics.ObserveMCPToolCall(upstreamID, remoteTool, reqStatus, duration)
}

func (tools knowledgeTools) rejectAdmittingBestEffort(ctx context.Context, id, reason string) {
	rejCtx, cancel := pg.DetachedTimeout(ctx, ledger.WriteTimeout)
	defer cancel()
	if _, err := tools.accounting.RejectAdmitting(rejCtx, id, reason); err != nil {
		tools.log.Warn("ledger reject admitting remote tool", "request_id", id, "reason", reason, "error", err)
	}
}

func (tools knowledgeTools) rejectAdmittingWithReleaseBestEffort(ctx context.Context, id, reason string) {
	rejCtx, cancel := pg.DetachedTimeout(ctx, ledger.WriteTimeout)
	defer cancel()
	if _, err := tools.accounting.RejectAdmittingWithRelease(rejCtx, id, reason); err != nil {
		tools.log.Warn("ledger reject admitting with release remote tool", "request_id", id, "reason", reason, "error", err)
	}
}
