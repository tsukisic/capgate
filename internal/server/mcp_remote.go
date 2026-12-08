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

// mergeRequestContext bridges both the MCP SDK call context and the underlying
// HTTP request context (disconnect, deadline, gateway shutdown) so older MCP
// protocol versions (e.g. 2025-03-26, 2025-11-25) also cancel in-flight calls
// promptly when the client disconnects.
func mergeRequestContext(sdkCtx, reqCtx context.Context) (context.Context, context.CancelFunc) {
	if reqCtx == nil || reqCtx == sdkCtx {
		return sdkCtx, func() {}
	}
	base := sdkCtx
	var cancelDeadline context.CancelFunc
	if deadline, ok := reqCtx.Deadline(); ok {
		if sdkDeadline, sdkOK := sdkCtx.Deadline(); !sdkOK || deadline.Before(sdkDeadline) {
			base, cancelDeadline = context.WithDeadline(sdkCtx, deadline)
		}
	}
	merged, cancel := context.WithCancelCause(base)
	stop := context.AfterFunc(reqCtx, func() {
		cancel(context.Cause(reqCtx))
	})
	return merged, func() {
		stop()
		cancel(nil)
		if cancelDeadline != nil {
			cancelDeadline()
		}
	}
}

func (tools knowledgeTools) authorizedUpstreamIDs() []string {
	if tools.mcpManager == nil || !tools.mcpManager.HasUpstreams() {
		return []string{}
	}
	if tools.access == nil {
		return nil
	}
	seen := make(map[string]struct{})
	ids := make([]string, 0)
	for capName := range tools.access.Plan.Capabilities {
		upstreamID, _, ok := mcproxy.SplitQualifiedName(capName)
		if !ok {
			continue
		}
		if _, dup := seen[upstreamID]; dup {
			continue
		}
		if _, configured := tools.mcpManager.LookupUpstream(upstreamID); configured && tools.access.AllowsCapability(capName) {
			seen[upstreamID] = struct{}{}
			ids = append(ids, upstreamID)
		}
	}
	return ids
}

func (tools knowledgeTools) consumerMayUseRemoteTools() bool {
	if tools.mcpManager == nil || !tools.mcpManager.HasUpstreams() {
		return false
	}
	ids := tools.authorizedUpstreamIDs()
	return ids == nil || len(ids) > 0
}

func (tools knowledgeTools) authorizedRemoteTools(ctx context.Context) []mcproxy.ToolSpec {
	if tools.mcpManager == nil || !tools.mcpManager.HasUpstreams() {
		return nil
	}
	ids := tools.authorizedUpstreamIDs()
	if ids != nil && len(ids) == 0 {
		return nil
	}
	all := tools.mcpManager.ListToolsForUpstreams(ctx, ids)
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

	attemptStatus, toolResult := classifyRemoteToolCall(ctx, r.Context(), upstreamID, remoteTool, callRes, callErr)
	outcome := buildRemoteToolOutcome(startedAt, upstreamID, remoteTool, callRes, attemptStatus)
	telemetryStatus := string(outcome.RequestStatus())

	if tools.accounting != nil {
		finishRes, finishErr := tools.accounting.FinishWithResult(invocation, outcome, price)
		if finishErr != nil {
			tools.log.Error("ledger finish remote tool", "request_id", id, "capability", qualifiedName, "error", finishErr)
		}
		if attemptStatus == call.StatusSucceeded && (finishErr != nil || !finishRes.Won) {
			toolResult, telemetryStatus = unconfirmedSettlementResult(finishErr)
		}
	}
	tools.recordRemoteToolTelemetry(ctx, id, toolCallID, upstreamID, remoteTool, startedAt, outcome, telemetryStatus)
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

	attemptStatus, toolResult := classifyRemoteToolCall(ctx, r.Context(), upstreamID, remoteTool, callRes, callErr)
	outcome := buildRemoteToolOutcome(startedAt, upstreamID, remoteTool, callRes, attemptStatus)
	telemetryStatus := string(outcome.RequestStatus())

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
	// Require terminal PG state and transactional Outbox commit before delivering
	// a successful result to the client. Never replay the upstream tool call.
	if attemptStatus == call.StatusSucceeded && (finishErr != nil || !finishRes.Won) {
		toolResult, telemetryStatus = unconfirmedSettlementResult(finishErr)
	}

	tools.recordRemoteToolTelemetry(ctx, id, toolCallID, upstreamID, remoteTool, startedAt, outcome, telemetryStatus)
	return toolResult
}

func unconfirmedSettlementResult(finishErr error) (*mcp.CallToolResult, string) {
	if finishErr != nil {
		return toolRejection("tool execution result could not be confirmed for settlement; the upstream tool may have already executed, do not automatically retry"), string(call.RequestUpstreamFailed)
	}
	return toolRejection("tool execution lost terminal settlement ownership; the upstream tool may have already executed, do not automatically retry"), string(call.RequestAbandoned)
}

func firstContextErr(ctxs ...context.Context) error {
	for _, c := range ctxs {
		if c != nil {
			if err := c.Err(); err != nil {
				return err
			}
		}
	}
	return nil
}

func classifyRemoteToolCall(
	parentCtx, httpCtx context.Context,
	upstreamID, remoteTool string,
	res mcproxy.CallResult,
	callErr error,
) (call.Status, *mcp.CallToolResult) {
	ctxErr := firstContextErr(parentCtx, httpCtx)
	if callErr != nil {
		var status call.Status
		switch {
		case ctxErr != nil:
			if errors.Is(ctxErr, context.DeadlineExceeded) {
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
	// Synchronously check both the merged call context and the raw HTTP request
	// context so a disconnect racing with an upstream success never bills even if
	// context.AfterFunc has not fired yet.
	if ctxErr != nil {
		if errors.Is(ctxErr, context.DeadlineExceeded) {
			return call.StatusRequestTimeout, toolRejection(formatRemoteToolError(upstreamID, remoteTool, context.DeadlineExceeded))
		}
		return call.StatusClientCanceled, toolRejection(formatRemoteToolError(upstreamID, remoteTool, context.Canceled))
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
	case errors.Is(err, mcproxy.ErrRedirectNotAllowed):
		return fmt.Sprintf("remote MCP upstream %q attempted a redirect, which is not allowed", upstreamID)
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
	outcome := call.Outcome{
		Status:  status,
		EndedAt: endedAt,
	}
	if res.Dispatched {
		outcome.Attempts = []call.Attempt{{
			Upstream:   upstreamID,
			Model:      remoteTool,
			Protocol:   protocol.ProtocolMCP,
			StartedAt:  attemptStart,
			EndedAt:    endedAt,
			HTTPStatus: res.HTTPStatus,
			Status:     status,
		}}
	}
	return outcome
}

func (tools knowledgeTools) recordRemoteToolTelemetry(
	ctx context.Context,
	requestID, toolCallID, upstreamID, remoteTool string,
	startedAt time.Time,
	outcome call.Outcome,
	reqStatus string,
) {
	duration := max(outcome.EndedAt.Sub(startedAt), 0)
	tools.observer.Record(ctx, requestID, observe.KindMCPTool, &observe.MCPToolPayload{
		ToolCallID: toolCallID,
		Upstream:   upstreamID,
		Tool:       remoteTool,
		Status:     reqStatus,
		DurationMs: duration.Milliseconds(),
	})
	tools.metrics.ObserveMCPToolCall(upstreamID, reqStatus, duration)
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
