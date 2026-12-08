package server

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/delegation"
	"github.com/tsukisic/capgate/internal/entitlement"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/requestid"
	"github.com/tsukisic/capgate/internal/tools/kb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var errDelegationSignerUnconfigured = errors.New("delegation signer is not configured")

// signDelegationContext attaches a signed delegation token to ctx when access
// is non-nil. Callers supply their own traceID source and error formatting.
func signDelegationContext(
	ctx context.Context,
	client *kb.Client,
	signer *delegation.Signer,
	access *entitlement.Snapshot,
	traceID string,
	caps []string,
	ingest bool,
) (context.Context, error) {
	if access == nil {
		return ctx, nil
	}
	if signer == nil {
		return nil, errDelegationSignerUnconfigured
	}
	now := time.Now()
	expiresAt := client.DeadlineFor(ctx, now).Add(delegation.SearchGrace)
	if ingest {
		expiresAt = now.Add(delegation.IngestTTL)
	}
	principal := identity.FromContext(ctx)
	token, err := signer.Sign(delegation.IssueParams{
		ConsumerID:  principal.ConsumerID,
		ProjectID:   principal.ProjectID,
		RequestID:   requestid.FromContext(ctx),
		TraceID:     traceID,
		ACL:         delegation.ACLFromGrants(access.Grants),
		Caps:        caps,
		PermVersion: delegation.PermVersion{Consumer: principal.ConsumerVersion, Plan: principal.PlanVersion},
		ExpiresAt:   expiresAt,
	})
	if err != nil {
		return nil, err
	}
	return delegation.WithToken(ctx, token), nil
}

// grpcErrorMapping is the single multi-column mapping table from gRPC status
// codes to HTTP KB API responses, MCP tool errors, and ledger request statuses.
type grpcErrorMapping struct {
	httpStatus  int
	httpMessage string // empty => use rpc.Message()
	mcpPrefix   string // non-empty => mcpPrefix + rpc.Message()
	mcpStatic   string // non-empty => fixed message
	mcpState    call.RequestStatus
	ingestState call.RequestStatus
}

var defaultGRPCErrorMapping = grpcErrorMapping{
	httpStatus:  http.StatusBadGateway,
	httpMessage: "knowledge service failed",
	mcpStatic:   "Knowledge tool failed. Check the gateway logs using X-Request-Id.",
	mcpState:    call.RequestUpstreamFailed,
	ingestState: call.RequestUpstreamFailed,
}

var grpcErrorTable = map[codes.Code]grpcErrorMapping{
	codes.InvalidArgument: {
		httpStatus:  http.StatusBadRequest,
		mcpPrefix:   "Check the tool arguments: ",
		mcpState:    call.RequestRejected,
		ingestState: call.RequestRejected,
	},
	codes.Unauthenticated: {
		httpStatus:  http.StatusUnauthorized,
		mcpPrefix:   "Authentication failed: ",
		mcpState:    call.RequestRejected,
		ingestState: call.RequestRejected,
	},
	codes.PermissionDenied: {
		httpStatus:  http.StatusForbidden,
		mcpPrefix:   "Permission denied: ",
		mcpState:    call.RequestRejected,
		ingestState: call.RequestRejected,
	},
	codes.NotFound: {
		httpStatus:  http.StatusNotFound,
		mcpState:    call.RequestRejected,
		ingestState: call.RequestUpstreamFailed,
	},
	codes.ResourceExhausted: {
		httpStatus:  http.StatusBadGateway,
		httpMessage: "knowledge service failed",
		mcpState:    call.RequestRejected,
		ingestState: call.RequestRejected,
	},
	codes.FailedPrecondition: {
		httpStatus:  http.StatusBadGateway,
		httpMessage: "knowledge service failed",
		mcpState:    call.RequestRejected,
		ingestState: call.RequestUpstreamFailed,
	},
	codes.Canceled: {
		httpStatus:  http.StatusServiceUnavailable,
		httpMessage: "knowledge request canceled",
		mcpStatic:   "Knowledge tool call canceled. Invoke the tool again if needed.",
		mcpState:    call.RequestClientCanceled,
		ingestState: call.RequestClientCanceled,
	},
	codes.DeadlineExceeded: {
		httpStatus:  http.StatusGatewayTimeout,
		httpMessage: "knowledge service deadline exceeded",
		mcpStatic:   "Knowledge service timed out. Retry, or narrow the scope or input.",
		mcpState:    call.RequestUpstreamFailed,
		ingestState: call.RequestUpstreamFailed,
	},
	codes.Unavailable: {
		httpStatus:  http.StatusServiceUnavailable,
		httpMessage: "knowledge service unavailable",
		mcpStatic:   "Knowledge service is unavailable. Retry shortly or check the gateway's knowledge service configuration.",
		mcpState:    call.RequestUpstreamFailed,
		ingestState: call.RequestUpstreamFailed,
	},
	codes.Unimplemented: {
		httpStatus:  http.StatusBadGateway,
		httpMessage: "knowledge service failed",
		mcpStatic:   "The knowledge service does not implement this tool's RPC. Check the deployed knowledge service version.",
		mcpState:    call.RequestUpstreamFailed,
		ingestState: call.RequestUpstreamFailed,
	},
}

func lookupGRPCError(code codes.Code) grpcErrorMapping {
	if m, ok := grpcErrorTable[code]; ok {
		return m
	}
	return defaultGRPCErrorMapping
}

func ingestRequestStatus(err error) call.RequestStatus {
	if err == nil {
		return call.RequestOK
	}
	return lookupGRPCError(status.Code(err)).ingestState
}

func httpGRPCError(method string, rpc *status.Status) (int, string) {
	if rpc.Code() == codes.ResourceExhausted && method == http.MethodPost {
		return http.StatusRequestEntityTooLarge, "upload exceeds 10 MiB"
	}
	m := lookupGRPCError(rpc.Code())
	if m.httpMessage != "" {
		return m.httpStatus, m.httpMessage
	}
	return m.httpStatus, rpc.Message()
}

func mcpGRPCError(ctx context.Context, rpc *status.Status) (call.RequestStatus, string) {
	m := lookupGRPCError(rpc.Code())
	if rpc.Code() == codes.NotFound {
		if toolNameFromContext(ctx) == getJobStatus {
			return m.mcpState, "Job not found. Check the job_id returned by save_knowledge or POST /api/kb/documents."
		}
		return m.mcpState, "Document not found. Use list_knowledge to find an available path."
	}
	if m.mcpStatic != "" {
		return m.mcpState, m.mcpStatic
	}
	return m.mcpState, m.mcpPrefix + rpc.Message()
}
