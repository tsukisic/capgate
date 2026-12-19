package server

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/tsukisic/capgate/internal/admission"
	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/consumerslots"
	"github.com/tsukisic/capgate/internal/delegation"
	"github.com/tsukisic/capgate/internal/entitlement"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/mcproxy"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/observe"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/requestid"
	"github.com/tsukisic/capgate/internal/tools/kb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const mcpServerInstructions = "Knowledge base over kb:// virtual paths. Follow progressive disclosure: " +
	"call list_knowledge (L0) to discover directories and documents, use search_knowledge or grep_knowledge to locate hits, " +
	"call read_document with outline=true (L1) to inspect a long document's section-to-chunk map before reading chunks, " +
	"and call read_document (L2) to read specific chunk ranges. " +
	"When citing retrieved knowledge in your answer, include verbatim kb://<path>#chunk-N references so citations remain traceable. " +
	"To upload local PDF, HTML, Markdown (MD), or plain text (TXT) files up to 30 MiB (requires KB write access), send multipart/form-data " +
	"(fields: path, file, optional repeated tags) to POST /api/kb/documents using the same Bearer API key, " +
	"then poll the returned job_id with get_job_status (when enabled in your plan) or GET /api/kb/jobs/:id."

type knowledgeTools struct {
	client            *kb.Client
	accounting        *ledger.Ledger
	log               *slog.Logger
	access            *entitlement.Snapshot
	signer            *delegation.Signer
	slots             consumerslots.ConsumerSlots
	admitter          *admission.Admission
	observer          *observe.Recorder
	metrics           *metrics.Metrics
	mcpManager        *mcproxy.Manager
	onDemandThreshold int
	exposureMode      string
}

type mcpOptions struct {
	signer            *delegation.Signer
	slots             consumerslots.ConsumerSlots
	admitter          *admission.Admission
	observer          *observe.Recorder
	metrics           *metrics.Metrics
	mcpManager        *mcproxy.Manager
	onDemandThreshold int
}

func RegisterMCP(r *gin.RouterGroup, client *kb.Client, accounting *ledger.Ledger, log *slog.Logger) {
	registerMCP(r, client, accounting, log, nil, nil, nil, nil)
}

func registerMCP(r *gin.RouterGroup, client *kb.Client, accounting *ledger.Ledger, log *slog.Logger, signer *delegation.Signer, slots consumerslots.ConsumerSlots, observer *observe.Recorder, m *metrics.Metrics) {
	registerMCPWithOptions(r, client, accounting, log, mcpOptions{
		signer:            signer,
		slots:             slots,
		observer:          observer,
		metrics:           m,
		onDemandThreshold: config.DefaultMCPOnDemandThreshold,
	})
}

func registerMCPWithOptions(r *gin.RouterGroup, client *kb.Client, accounting *ledger.Ledger, log *slog.Logger, opts mcpOptions) {
	schemaCache := &mcp.SchemaCache{}
	baseOptions := &mcp.ServerOptions{
		Instructions: mcpServerInstructions,
		Logger:       log,
		SchemaCache:  schemaCache,
	}
	handler := mcp.NewStreamableHTTPHandler(func(r *http.Request) *mcp.Server {
		mode, _ := parseExposureMode(r.Header.Get(mcpExposureHeader))
		tools := knowledgeTools{
			client:            client,
			accounting:        accounting,
			log:               log,
			access:            entitlement.FromContext(r.Context()),
			signer:            opts.signer,
			slots:             opts.slots,
			admitter:          opts.admitter,
			observer:          opts.observer,
			metrics:           opts.metrics,
			mcpManager:        opts.mcpManager,
			onDemandThreshold: opts.onDemandThreshold,
			exposureMode:      mode,
		}
		server := mcp.NewServer(&mcp.Implementation{Name: "capgate"}, baseOptions)
		tools.register(server)
		server.AddReceivingMiddleware(tools.dispatchMiddleware(r))
		return server
	}, &mcp.StreamableHTTPOptions{
		Stateless: true, JSONResponse: true, PropagateRequestCancellation: true, Logger: log,
		// A Markdown byte may occupy six JSON bytes when Unicode-escaped.
		MaxRequestBodyBytes: 6*kb.MaxMarkdownBytes + 1024*1024,
	})
	r.Any("", func(c *gin.Context) {
		if _, ok := parseExposureMode(c.GetHeader(mcpExposureHeader)); !ok {
			protocol.WriteError(c.Writer, http.StatusBadRequest, "invalid_request", "X-MCP-Exposure must be deferred or full")
			return
		}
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

func (tools knowledgeTools) dispatchMiddleware(r *http.Request) mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		var firstCall atomic.Bool
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			switch method {
			case "prompts/get":
				return tools.handlePromptsGet(ctx, method, req, next)
			case "initialize", "server/discover":
				return tools.handleInitializeOrDiscover(ctx, method, req, next, r)
			case "tools/list":
				return tools.handleToolsList(ctx, method, req, next, r)
			case "tools/call":
				return tools.handleToolsCall(ctx, method, req, next, r, &firstCall)
			default:
				return next(ctx, method, req)
			}
		}
	}
}

func (tools knowledgeTools) handlePromptsGet(ctx context.Context, method string, req mcp.Request, next mcp.MethodHandler) (mcp.Result, error) {
	getReq, ok := req.(*mcp.GetPromptRequest)
	if !ok || getReq.Params == nil {
		return nil, &jsonrpc.Error{
			Code:    jsonrpc.CodeInvalidParams,
			Message: "invalid prompt request",
		}
	}
	if !tools.allowsPrompt(getReq.Params.Name) {
		if getReq.Params.Name == kbUsageGuidePrompt {
			return nil, &jsonrpc.Error{
				Code:    jsonrpc.CodeInvalidParams,
				Message: "knowledge prompt is not allowed by the consumer plan and grants",
			}
		}
		return nil, &jsonrpc.Error{
			Code:    jsonrpc.CodeInvalidParams,
			Message: fmt.Sprintf("unknown prompt %q", getReq.Params.Name),
		}
	}
	return next(ctx, method, req)
}

func (tools knowledgeTools) handleInitializeOrDiscover(ctx context.Context, method string, req mcp.Request, next mcp.MethodHandler, r *http.Request) (mcp.Result, error) {
	res, err := next(ctx, method, req)
	if err != nil {
		return res, err
	}
	reqCtx, cancelReq := mergeRequestContext(ctx, r.Context())
	authorized := tools.authorizedRemoteTools(reqCtx)
	cancelReq()
	if len(authorized) > 0 {
		deferred := useDeferredExposure(tools.exposureMode, tools.onDemandThreshold, len(authorized))
		instructions := buildMCPInstructions(len(authorized), deferred)
		switch typed := res.(type) {
		case *mcp.InitializeResult:
			typed.Instructions = instructions
			if typed.Capabilities == nil {
				typed.Capabilities = &mcp.ServerCapabilities{}
			}
			if typed.Capabilities.Tools == nil {
				typed.Capabilities.Tools = &mcp.ToolCapabilities{}
			}
		case *mcp.DiscoverResult:
			typed.Instructions = instructions
			if typed.Capabilities == nil {
				typed.Capabilities = &mcp.ServerCapabilities{}
			}
			if typed.Capabilities.Tools == nil {
				typed.Capabilities.Tools = &mcp.ToolCapabilities{}
			}
		}
	}
	return res, nil
}

func (tools knowledgeTools) handleToolsList(ctx context.Context, method string, req mcp.Request, next mcp.MethodHandler, r *http.Request) (mcp.Result, error) {
	res, err := next(ctx, method, req)
	if err != nil {
		return res, err
	}
	listRes, ok := res.(*mcp.ListToolsResult)
	if !ok || listRes == nil {
		return res, nil
	}
	reqCtx, cancelReq := mergeRequestContext(ctx, r.Context())
	authorized := tools.authorizedRemoteTools(reqCtx)
	cancelReq()
	if len(authorized) == 0 {
		return listRes, nil
	}
	if useDeferredExposure(tools.exposureMode, tools.onDemandThreshold, len(authorized)) {
		listRes.Tools = append(listRes.Tools, findToolsSpec(authorized), callToolSpec())
	} else {
		for _, spec := range authorized {
			listRes.Tools = append(listRes.Tools, spec.Tool)
		}
	}
	return listRes, nil
}

func (tools knowledgeTools) handleToolsCall(ctx context.Context, method string, req mcp.Request, next mcp.MethodHandler, r *http.Request, firstCall *atomic.Bool) (mcp.Result, error) {
	callReq := req.(*mcp.CallToolRequest)
	name := callReq.Params.Name
	if name == findToolsName {
		if !tools.consumerMayUseRemoteTools() {
			return toolRejection("remote tool discovery is not allowed by the consumer plan"), nil
		}
		reqCtx, cancelReq := mergeRequestContext(ctx, r.Context())
		authorized := tools.authorizedRemoteTools(reqCtx)
		cancelReq()
		return handleFindTools(authorized, callReq.Params.Arguments), nil
	}
	if name == callToolName {
		targetName, innerArgs, err := parseCallToolInput(callReq.Params.Arguments)
		if err != nil {
			return toolRejection(err.Error()), nil
		}
		reqCtx, cancelReq := mergeRequestContext(ctx, r.Context())
		defer cancelReq()
		return tools.executeRemoteTool(reqCtx, r, firstCall, targetName, innerArgs), nil
	}
	if _, _, isRemote := mcproxy.SplitQualifiedName(name); isRemote {
		reqCtx, cancelReq := mergeRequestContext(ctx, r.Context())
		defer cancelReq()
		return tools.executeRemoteTool(reqCtx, r, firstCall, name, callReq.Params.Arguments), nil
	}
	return tools.handleBuiltinToolCall(ctx, method, req, next, r, firstCall, name)
}

func (tools knowledgeTools) handleBuiltinToolCall(ctx context.Context, method string, req mcp.Request, next mcp.MethodHandler, r *http.Request, firstCall *atomic.Bool, name string) (mcp.Result, error) {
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
	state, message := mcpGRPCError(ctx, rpc)
	ctx.Value(toolFailureKey{}).(*toolFailure).state = state
	if state == call.RequestUpstreamFailed {
		tools.log.Warn("knowledge tool failed", "request_id", requestid.FromContext(ctx), "grpc_code", rpc.Code().String())
	}
	return errors.New(message)
}
