package server

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/tsukisic/gateway/internal/call"
	"github.com/tsukisic/gateway/internal/consumerslots"
	"github.com/tsukisic/gateway/internal/delegation"
	"github.com/tsukisic/gateway/internal/entitlement"
	"github.com/tsukisic/gateway/internal/identity"
	"github.com/tsukisic/gateway/internal/ledger"
	"github.com/tsukisic/gateway/internal/metrics"
	"github.com/tsukisic/gateway/internal/observe"
	"github.com/tsukisic/gateway/internal/requestid"
	"github.com/tsukisic/gateway/internal/tools/kb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const mcpServerInstructions = "Knowledge base over kb:// virtual paths. Follow progressive disclosure: " +
	"call list_knowledge (L0) to discover directories and documents, use search_knowledge or grep_knowledge to locate hits, " +
	"call read_document with outline=true (L1) to inspect a long document's section-to-chunk map before reading chunks, " +
	"and call read_document (L2) to read specific chunk ranges. " +
	"When citing retrieved knowledge in your answer, include verbatim kb://<path>#chunk-N references so citations remain traceable."

type knowledgeTools struct {
	client     *kb.Client
	accounting *ledger.Ledger
	log        *slog.Logger
	access     *entitlement.Snapshot
	signer     *delegation.Signer
	slots      consumerslots.ConsumerSlots
	observer   *observe.Recorder
	metrics    *metrics.Metrics
}

func RegisterMCP(r *gin.RouterGroup, client *kb.Client, accounting *ledger.Ledger, log *slog.Logger) {
	registerMCP(r, client, accounting, log, nil, nil, nil, nil)
}

func registerMCP(r *gin.RouterGroup, client *kb.Client, accounting *ledger.Ledger, log *slog.Logger, signer *delegation.Signer, slots consumerslots.ConsumerSlots, observer *observe.Recorder, m *metrics.Metrics) {
	options := &mcp.ServerOptions{
		Instructions: mcpServerInstructions,
		Logger:       log,
		SchemaCache:  &mcp.SchemaCache{},
	}
	handler := mcp.NewStreamableHTTPHandler(func(r *http.Request) *mcp.Server {
		tools := knowledgeTools{
			client: client, accounting: accounting, log: log,
			access:   entitlement.FromContext(r.Context()),
			signer:   signer,
			slots:    slots,
			observer: observer,
			metrics:  m,
		}
		server := mcp.NewServer(&mcp.Implementation{Name: "gateway"}, options)
		tools.register(server)
		server.AddReceivingMiddleware(tools.record(r))
		return server
	}, &mcp.StreamableHTTPOptions{
		Stateless: true, JSONResponse: true, PropagateRequestCancellation: true, Logger: log,
		// A Markdown byte may occupy six JSON bytes when Unicode-escaped.
		MaxRequestBodyBytes: 6*kb.MaxUploadBytes + 1024*1024,
	})
	r.Any("", func(c *gin.Context) {
		handler.ServeHTTP(c.Writer, c.Request)
	})
}

// toolFailure lets the handler retain a gRPC failure's classification through
// the SDK's conversion of a handler error to a CallToolResult.
type toolFailure struct{ state call.RequestStatus }

type toolFailureKey struct{}

// pendingObservation carries one tool call's observation payload from the tool
// handler, which knows what it delivered, to the middleware, which knows the
// request and tool call IDs and owns the best-effort write.
type pendingObservation struct {
	kind    string
	payload observe.ToolCallIdentified
}

type pendingObservationKey struct{}

type toolNameKey struct{}

func withToolName(ctx context.Context, name string) context.Context {
	return context.WithValue(ctx, toolNameKey{}, name)
}

// toolNameFromContext names the running tool so error messages can be specific.
func toolNameFromContext(ctx context.Context) string {
	name, _ := ctx.Value(toolNameKey{}).(string)
	return name
}

// observeToolCall attaches the delivered ranges and funnel of one successful
// tool call to the request. Handlers call it with metadata only.
func observeToolCall(ctx context.Context, kind string, payload observe.ToolCallIdentified) {
	pending, ok := ctx.Value(pendingObservationKey{}).(*pendingObservation)
	if !ok {
		return
	}
	pending.kind = kind
	pending.payload = payload
}

func (tools knowledgeTools) record(r *http.Request) mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		var firstCall atomic.Bool
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method != "tools/call" {
				return next(ctx, method, req)
			}
			name := req.(*mcp.CallToolRequest).Params.Name
			if !tools.allows(name) {
				return toolRejection("knowledge tool is not allowed by the consumer plan and grants"), nil
			}
			if tools.access != nil && tools.slots != nil {
				leaseCtx, release, ok, err := consumerslots.Acquire(ctx, tools.slots, tools.access.SlotKey, tools.access.SlotLimit, "consumer")
				if err != nil {
					return toolRejection("admission_unavailable: admission service is unavailable"), nil
				}
				if !ok {
					return toolRejection("consumer_concurrency: consumer concurrency limit exceeded"), nil
				}
				defer release()
				ctx = leaseCtx
			}
			principal := identity.FromContext(r.Context())
			id := requestid.FromContext(r.Context())
			// Older protocol versions can batch several calls in one POST.
			if !firstCall.CompareAndSwap(false, true) {
				id = rand.Text()
			}
			traceID := resolveTraceID(r)
			invocation := call.Call{
				ID: id, ToolCallID: rand.Text(), Capability: name,
				StartedAt: time.Now(),
			}
			startCtx, cancel := context.WithTimeout(ctx, ledger.WriteTimeout)
			err := tools.accounting.StartTool(startCtx, invocation, principal, r.Header.Get("X-Client"), traceID)
			cancel()
			if err != nil {
				tools.log.Error("ledger start tool", "request_id", id, "error", err)
				result := &mcp.CallToolResult{}
				result.SetError(errors.New("tool accounting is unavailable, retry shortly"))
				return result, nil
			}

			failure := &toolFailure{state: call.RequestRejected}
			pending := &pendingObservation{}
			ctx = identity.WithContext(ctx, principal)
			ctx = context.WithValue(ctx, toolFailureKey{}, failure)
			ctx = context.WithValue(ctx, pendingObservationKey{}, pending)
			ctx = withToolName(ctx, name)
			ctx = requestid.WithContext(ctx, id)
			ctx = withTraceID(ctx, traceID)
			result, err := next(ctx, method, req)
			state := failure.state
			if response, ok := result.(*mcp.CallToolResult); err == nil && ok && response != nil && !response.IsError {
				state = call.RequestOK
			}
			if finishErr := tools.accounting.FinishWithoutAttempts(invocation, state, time.Now()); finishErr != nil {
				tools.log.Error("ledger finish tool", "request_id", id, "error", finishErr)
			}
			if pending.payload != nil {
				pending.payload.SetToolCallID(invocation.ToolCallID)
				tools.observer.Record(ctx, id, pending.kind, pending.payload)
			}
			return result, err
		}
	}
}

func toolRejection(message string) *mcp.CallToolResult {
	result := &mcp.CallToolResult{}
	result.SetError(errors.New(message))
	return result
}

func addKnowledgeTool[In any](tools knowledgeTools, server *mcp.Server, tool *mcp.Tool, handle func(context.Context, In) (string, any, error)) {
	if !tools.allows(tool.Name) {
		return
	}
	mcp.AddTool(server, tool, func(ctx context.Context, _ *mcp.CallToolRequest, input In) (*mcp.CallToolResult, any, error) {
		if tools.client == nil {
			err := status.Error(codes.Unavailable, "knowledge service is disabled")
			return nil, nil, tools.toolError(ctx, err)
		}
		text, output, err := handle(ctx, input)
		if err != nil {
			return nil, nil, tools.toolError(ctx, err)
		}
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: text}}}, output, nil
	})
}

func (tools knowledgeTools) toolError(ctx context.Context, err error) error {
	rpc := status.Convert(err)
	var state call.RequestStatus
	var message string
	switch rpc.Code() {
	case codes.InvalidArgument:
		state, message = call.RequestRejected, "Check the tool arguments: "+rpc.Message()
	case codes.Unauthenticated:
		state, message = call.RequestRejected, "Authentication failed: "+rpc.Message()
	case codes.PermissionDenied:
		state, message = call.RequestRejected, "Permission denied: "+rpc.Message()
	case codes.ResourceExhausted:
		state, message = call.RequestRejected, rpc.Message()
	case codes.NotFound:
		state = call.RequestRejected
		if toolNameFromContext(ctx) == getJobStatus {
			message = "Job not found. Check the job_id returned by save_knowledge."
		} else {
			message = "Document not found. Use list_knowledge to find an available path."
		}
	case codes.FailedPrecondition:
		state, message = call.RequestRejected, rpc.Message()
	case codes.Canceled:
		state, message = call.RequestClientCanceled, "Knowledge tool call canceled. Invoke the tool again if needed."
	case codes.DeadlineExceeded:
		state, message = call.RequestUpstreamFailed, "Knowledge service timed out. Retry, or narrow the scope or input."
	case codes.Unavailable:
		state, message = call.RequestUpstreamFailed, "Knowledge service is unavailable. Retry shortly or check the gateway's knowledge service configuration."
	case codes.Unimplemented:
		state, message = call.RequestUpstreamFailed, "The knowledge service does not implement this tool's RPC. Check the deployed knowledge service version."
	default:
		state, message = call.RequestUpstreamFailed, "Knowledge tool failed. Check the gateway logs using X-Request-Id."
	}
	ctx.Value(toolFailureKey{}).(*toolFailure).state = state
	if state == call.RequestUpstreamFailed {
		tools.log.Warn("knowledge tool failed", "request_id", requestid.FromContext(ctx), "grpc_code", rpc.Code().String())
	}
	return errors.New(message)
}
