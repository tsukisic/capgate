// Package mcproxy manages stateless remote Streamable HTTP MCP upstreams,
// paginated tool catalog caching, credential isolation, and single-attempt calls.
package mcproxy

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/pricing"
	"golang.org/x/sync/singleflight"
)

const (
	maxListPages               = 50
	maxToolsPerUpstream        = 500
	maxCatalogBytesPerUpstream = 4 * 1024 * 1024
	maxCatalogFailureBackoff   = 5 * time.Second
	maxIdleConnsPerUpstream    = 32
	idleConnTimeout            = 90 * time.Second
)

// ToolSpec describes one namespaced tool discovered from a remote MCP upstream.
type ToolSpec struct {
	QualifiedName string
	UpstreamID    string
	RemoteName    string
	Tool          *mcp.Tool
	Price         pricing.Snapshot
}

// CallResult carries the outcome metadata of a single remote tools/call attempt.
type CallResult struct {
	Result     *mcp.CallToolResult
	HTTPStatus int
	Dispatched bool
	StartedAt  time.Time
	EndedAt    time.Time
}

// SplitQualifiedName parses "<upstream_id>__<remote_tool>" into its two non-empty parts.
func SplitQualifiedName(name string) (upstreamID, remoteTool string, ok bool) {
	upstreamID, remoteTool, ok = strings.Cut(name, "__")
	if !ok || upstreamID == "" || remoteTool == "" {
		return "", "", false
	}
	return upstreamID, remoteTool, true
}

// Manager coordinates stateless remote MCP upstreams and their cached tool catalogs.
type Manager struct {
	log        *slog.Logger
	baseCtx    context.Context
	baseCancel context.CancelFunc
	byID       map[string]*upstreamClient
	ordered    []*upstreamClient
}

// New constructs a Manager for the configured remote MCP upstreams.
func New(upstreams []config.MCPUpstream, log *slog.Logger) *Manager {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	baseCtx, baseCancel := context.WithCancel(context.Background())
	m := &Manager{
		log:        log,
		baseCtx:    baseCtx,
		baseCancel: baseCancel,
		byID:       make(map[string]*upstreamClient, len(upstreams)),
		ordered:    make([]*upstreamClient, 0, len(upstreams)),
	}
	for _, raw := range upstreams {
		u := newUpstreamClient(raw.WithDefaults(), baseCtx, log)
		m.byID[u.cfg.ID] = u
		m.ordered = append(m.ordered, u)
	}
	return m
}

// HasUpstreams reports whether at least one remote MCP upstream is configured.
func (m *Manager) HasUpstreams() bool {
	return m != nil && len(m.ordered) > 0
}

// LookupUpstream checks whether upstreamID is configured and returns its pricing snapshot.
func (m *Manager) LookupUpstream(upstreamID string) (pricing.Snapshot, bool) {
	if m == nil {
		return pricing.Snapshot{}, false
	}
	u, ok := m.byID[upstreamID]
	if !ok {
		return pricing.Snapshot{}, false
	}
	return u.price, true
}

// ListTools returns the merged, lexicographically sorted catalog of tools across
// all healthy configured upstreams. Failing upstreams are logged and omitted
// without blocking healthy upstreams.
func (m *Manager) ListTools(ctx context.Context) []ToolSpec {
	return m.ListToolsForUpstreams(ctx, nil)
}

// ListToolsForUpstreams returns the merged, lexicographically sorted catalog of
// tools for the named upstreams only (or all configured upstreams when
// upstreamIDs is nil). Passing a non-nil empty slice queries nothing.
func (m *Manager) ListToolsForUpstreams(ctx context.Context, upstreamIDs []string) []ToolSpec {
	if m == nil || len(m.ordered) == 0 {
		return nil
	}
	var targets []*upstreamClient
	if upstreamIDs == nil {
		targets = m.ordered
	} else {
		if len(upstreamIDs) == 0 {
			return nil
		}
		seen := make(map[string]struct{}, len(upstreamIDs))
		targets = make([]*upstreamClient, 0, len(upstreamIDs))
		for _, id := range upstreamIDs {
			if _, dup := seen[id]; dup {
				continue
			}
			if u, ok := m.byID[id]; ok {
				seen[id] = struct{}{}
				targets = append(targets, u)
			}
		}
		if len(targets) == 0 {
			return nil
		}
	}

	perUpstream := make([][]ToolSpec, len(targets))
	var wg sync.WaitGroup
	for i, u := range targets {
		wg.Go(func() {
			specs, err := u.listTools(ctx)
			if err != nil {
				m.log.Warn("remote mcp catalog fetch failed", "upstream", u.cfg.ID, "error", err)
				return
			}
			perUpstream[i] = specs
		})
	}
	wg.Wait()

	var total int
	for _, specs := range perUpstream {
		total += len(specs)
	}
	if total == 0 {
		return nil
	}
	merged := make([]ToolSpec, 0, total)
	for _, specs := range perUpstream {
		merged = append(merged, specs...)
	}
	slices.SortFunc(merged, func(a, b ToolSpec) int {
		return cmp.Compare(a.QualifiedName, b.QualifiedName)
	})
	return merged
}

// CallTool executes a single tools/call against the named remote upstream without
// automatic replay. On transport or session failure, that session pointer is closed
// and invalidated so the next call rebuilds a fresh session.
func (m *Manager) CallTool(ctx context.Context, upstreamID, remoteTool string, args any, traceID string) (CallResult, error) {
	if m == nil {
		return CallResult{}, ErrUnknownUpstream
	}
	u, ok := m.byID[upstreamID]
	if !ok {
		return CallResult{}, ErrUnknownUpstream
	}
	return u.callTool(ctx, remoteTool, args, traceID)
}

// Close closes all active remote sessions and idle HTTP transports.
func (m *Manager) Close() {
	if m == nil {
		return
	}
	m.baseCancel()
	for _, u := range m.ordered {
		u.close()
	}
}

type upstreamClient struct {
	cfg        config.MCPUpstream
	price      pricing.Snapshot
	origin     *url.URL
	baseCtx    context.Context
	log        *slog.Logger
	transport  *http.Transport
	httpClient *http.Client

	sessionMu    sync.Mutex
	session      *mcp.ClientSession
	closed       bool
	closeWG      sync.WaitGroup
	connectGroup singleflight.Group

	catalogMu          sync.RWMutex
	catalog            []ToolSpec
	catalogExpiresAt   time.Time
	catalogLoaded      bool
	catalogFailedUntil time.Time
	catalogLastErr     error
	catalogGroup       singleflight.Group
}

func newUpstreamClient(cfg config.MCPUpstream, baseCtx context.Context, log *slog.Logger) *upstreamClient {
	origin, _ := url.Parse(cfg.URL)
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConns = maxIdleConnsPerUpstream
	tr.MaxIdleConnsPerHost = maxIdleConnsPerUpstream
	tr.IdleConnTimeout = idleConnTimeout

	u := &upstreamClient{
		cfg:       cfg,
		price:     cfg.Price.Snapshot(),
		origin:    origin,
		baseCtx:   baseCtx,
		log:       log,
		transport: tr,
	}
	u.httpClient = &http.Client{
		Transport: &upstreamRoundTripper{
			base:             tr,
			apiKeyEnv:        cfg.APIKeyEnv,
			maxResponseBytes: cfg.MaxResponseBytes,
		},
		// Refuse all redirects so credentials are never leaked cross-origin and
		// same-origin 307/308 responses can never silently replay POST tools/call.
		CheckRedirect: func(req *http.Request, _ []*http.Request) error {
			if !sameOrigin(u.origin, req.URL) {
				return ErrCrossOriginRedirect
			}
			return ErrRedirectNotAllowed
		},
	}
	return u
}

func (u *upstreamClient) dialSession(ctx context.Context, tracker *callTracker) (*mcp.ClientSession, error) {
	dialCtx := withCallTracker(ctx, tracker)
	client := mcp.NewClient(&mcp.Implementation{Name: "capgate"}, &mcp.ClientOptions{
		Capabilities:   &mcp.ClientCapabilities{},
		MultiRoundTrip: &mcp.MultiRoundTripOptions{Disabled: true},
		Logger:         u.log,
	})
	transport := &mcp.StreamableClientTransport{
		Endpoint:             u.cfg.URL,
		HTTPClient:           u.httpClient,
		DisableStandaloneSSE: true,
		MaxRetries:           -1,
		MaxEventSize:         int(u.cfg.MaxResponseBytes),
	}
	sess, err := client.Connect(dialCtx, transport, nil)
	// Reject peers that emitted Mcp-Session-Id on any handshake step (for example,
	// server/discover before SDK fallback to legacy initialize).
	if tracker.stateful.Load() {
		if sess != nil {
			_ = sess.Close()
		}
		return nil, ErrStatefulUpstream
	}
	if err != nil {
		return nil, normalizeError(err, tracker)
	}
	return sess, nil
}

type connectOutcome struct {
	session    *mcp.ClientSession
	httpStatus int
}

func (u *upstreamClient) getSession(ctx context.Context) (*mcp.ClientSession, int, error) {
	u.sessionMu.Lock()
	if u.closed {
		u.sessionMu.Unlock()
		return nil, 0, ErrManagerClosed
	}
	if u.session != nil {
		sess := u.session
		u.sessionMu.Unlock()
		return sess, 0, nil
	}
	u.sessionMu.Unlock()

	ch := u.connectGroup.DoChan("connect", func() (any, error) {
		u.sessionMu.Lock()
		if u.closed {
			u.sessionMu.Unlock()
			return connectOutcome{}, ErrManagerClosed
		}
		if u.session != nil {
			sess := u.session
			u.sessionMu.Unlock()
			return connectOutcome{session: sess}, nil
		}
		u.sessionMu.Unlock()

		initCtx, cancel := context.WithTimeout(u.baseCtx, u.cfg.Timeout)
		defer cancel()
		tracker := &callTracker{}

		sess, err := u.dialSession(initCtx, tracker)
		if err != nil {
			return connectOutcome{httpStatus: tracker.getHTTPStatus()}, err
		}

		u.sessionMu.Lock()
		if u.closed {
			u.sessionMu.Unlock()
			_ = sess.Close()
			return connectOutcome{}, ErrManagerClosed
		}
		u.session = sess
		u.sessionMu.Unlock()
		return connectOutcome{session: sess, httpStatus: tracker.getHTTPStatus()}, nil
	})

	select {
	case res := <-ch:
		out, _ := res.Val.(connectOutcome)
		return out.session, out.httpStatus, res.Err
	case <-ctx.Done():
		return nil, 0, ctx.Err()
	}
}

func (u *upstreamClient) invalidateSession(bad *mcp.ClientSession) {
	if bad == nil {
		return
	}
	u.sessionMu.Lock()
	var toClose *mcp.ClientSession
	if u.session == bad {
		toClose = u.session
		u.session = nil
		// Register on closeWG while holding sessionMu so concurrent close()
		// cannot observe an empty session and empty WaitGroup before the close
		// goroutine starts.
		u.closeWG.Add(1)
	}
	u.sessionMu.Unlock()
	if toClose != nil {
		go func() {
			defer u.closeWG.Done()
			_ = toClose.Close()
		}()
	}
}

func (u *upstreamClient) close() {
	u.sessionMu.Lock()
	u.closed = true
	sess := u.session
	u.session = nil
	u.sessionMu.Unlock()
	u.transport.CloseIdleConnections()
	if sess != nil {
		_ = sess.Close()
	}
	u.closeWG.Wait()
}

func (u *upstreamClient) listTools(ctx context.Context) ([]ToolSpec, error) {
	now := time.Now()
	u.catalogMu.RLock()
	if u.catalogLoaded && now.Before(u.catalogExpiresAt) {
		cached := u.catalog
		u.catalogMu.RUnlock()
		return cached, nil
	}
	if now.Before(u.catalogFailedUntil) {
		err := u.catalogLastErr
		u.catalogMu.RUnlock()
		return nil, err
	}
	u.catalogMu.RUnlock()

	ch := u.catalogGroup.DoChan("list", func() (any, error) {
		now := time.Now()
		u.catalogMu.RLock()
		if u.catalogLoaded && now.Before(u.catalogExpiresAt) {
			cached := u.catalog
			u.catalogMu.RUnlock()
			return cached, nil
		}
		if now.Before(u.catalogFailedUntil) {
			err := u.catalogLastErr
			u.catalogMu.RUnlock()
			return nil, err
		}
		u.catalogMu.RUnlock()

		fetchCtx, cancel := context.WithTimeout(u.baseCtx, u.cfg.Timeout)
		defer cancel()
		tracker := &callTracker{}
		fetchCtx = withCallTracker(fetchCtx, tracker)

		// Use an ephemeral discovery session over the shared HTTP pool so SDK
		// per-session toolsCache entries (modern ttlMs and rotating pagination
		// cursors) never outlive one refresh or override catalog_ttl.
		sess, err := u.dialSession(fetchCtx, tracker)
		if err != nil {
			u.recordCatalogFailure(err)
			return nil, err
		}
		defer func() { _ = sess.Close() }()

		specs, err := u.fetchAllPages(fetchCtx, sess, tracker)
		if err != nil {
			u.recordCatalogFailure(err)
			return nil, err
		}

		u.catalogMu.Lock()
		u.catalog = specs
		u.catalogExpiresAt = time.Now().Add(u.cfg.CatalogTTL)
		u.catalogLoaded = true
		u.catalogFailedUntil = time.Time{}
		u.catalogLastErr = nil
		u.catalogMu.Unlock()
		return specs, nil
	})

	select {
	case res := <-ch:
		if res.Err != nil {
			return nil, res.Err
		}
		specs, _ := res.Val.([]ToolSpec)
		return specs, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (u *upstreamClient) recordCatalogFailure(err error) {
	backoff := min(u.cfg.CatalogTTL, maxCatalogFailureBackoff)
	if backoff <= 0 {
		return
	}
	u.catalogMu.Lock()
	u.catalogFailedUntil = time.Now().Add(backoff)
	u.catalogLastErr = err
	u.catalogMu.Unlock()
}

func (u *upstreamClient) fetchAllPages(ctx context.Context, sess *mcp.ClientSession, tracker *callTracker) ([]ToolSpec, error) {
	seenNames := make(map[string]struct{})
	seenCursors := make(map[string]struct{})
	var specs []ToolSpec
	var totalBytes int
	cursor := ""

	for page := range maxListPages {
		res, err := sess.ListTools(ctx, &mcp.ListToolsParams{Cursor: cursor})
		if err != nil {
			return nil, normalizeError(err, tracker)
		}
		if res != nil {
			for _, rawTool := range res.Tools {
				if rawTool == nil {
					continue
				}
				remoteName := strings.TrimSpace(rawTool.Name)
				if remoteName == "" {
					continue
				}
				if _, dup := seenNames[remoteName]; dup {
					continue
				}
				if len(specs) >= maxToolsPerUpstream {
					u.log.Warn("remote mcp tool catalog truncated by tool count cap",
						"upstream", u.cfg.ID, "cap", maxToolsPerUpstream)
					goto done
				}
				qualified := u.cfg.ID + "__" + remoteName
				cloned, sizeBytes := cloneTool(rawTool, qualified)
				if totalBytes+sizeBytes > maxCatalogBytesPerUpstream {
					u.log.Warn("remote mcp tool catalog truncated by byte cap",
						"upstream", u.cfg.ID, "cap_bytes", maxCatalogBytesPerUpstream)
					goto done
				}
				totalBytes += sizeBytes
				seenNames[remoteName] = struct{}{}
				specs = append(specs, ToolSpec{
					QualifiedName: qualified,
					UpstreamID:    u.cfg.ID,
					RemoteName:    remoteName,
					Tool:          cloned,
					Price:         u.price,
				})
			}
		}
		if res == nil || res.NextCursor == "" {
			break
		}
		if _, loop := seenCursors[res.NextCursor]; loop {
			u.log.Warn("remote mcp list_tools pagination cursor repeated", "upstream", u.cfg.ID)
			break
		}
		seenCursors[res.NextCursor] = struct{}{}
		cursor = res.NextCursor
		if page == maxListPages-1 {
			u.log.Warn("remote mcp list_tools pagination reached page cap",
				"upstream", u.cfg.ID, "cap_pages", maxListPages)
		}
	}

done:
	slices.SortFunc(specs, func(a, b ToolSpec) int {
		return cmp.Compare(a.QualifiedName, b.QualifiedName)
	})
	return specs, nil
}

func (u *upstreamClient) callTool(ctx context.Context, remoteTool string, args any, traceID string) (CallResult, error) {
	startedAt := time.Now()
	callCtx, cancel := context.WithTimeout(ctx, u.cfg.Timeout)
	defer cancel()

	sess, initStatus, err := u.getSession(callCtx)
	if err != nil {
		return CallResult{
			HTTPStatus: initStatus,
			Dispatched: false,
			StartedAt:  startedAt,
			EndedAt:    time.Now(),
		}, normalizeError(err, nil)
	}

	tracker := &callTracker{}
	callCtx = withTraceID(callCtx, traceID)
	callCtx = withCallTracker(callCtx, tracker)

	normalizedArgs := normalizeArguments(args)
	res, err := sess.CallTool(callCtx, &mcp.CallToolParams{
		Name:      remoteTool,
		Arguments: normalizedArgs,
	})
	endedAt := time.Now()
	if err != nil {
		normErr := normalizeError(err, tracker)
		if shouldInvalidateSession(normErr, tracker) {
			u.invalidateSession(sess)
		}
		return CallResult{
			HTTPStatus: tracker.getHTTPStatus(),
			Dispatched: tracker.wasDispatched(),
			StartedAt:  startedAt,
			EndedAt:    endedAt,
		}, normErr
	}
	if tracker.stateful.Load() {
		u.invalidateSession(sess)
		return CallResult{
			HTTPStatus: tracker.getHTTPStatus(),
			Dispatched: tracker.wasDispatched(),
			StartedAt:  startedAt,
			EndedAt:    endedAt,
		}, ErrStatefulUpstream
	}
	if tracker.tooLarge.Load() {
		u.invalidateSession(sess)
		return CallResult{
			HTTPStatus: tracker.getHTTPStatus(),
			Dispatched: tracker.wasDispatched(),
			StartedAt:  startedAt,
			EndedAt:    endedAt,
		}, ErrResponseTooLarge
	}
	return CallResult{
		Result:     res,
		HTTPStatus: tracker.getHTTPStatus(),
		Dispatched: tracker.wasDispatched(),
		StartedAt:  startedAt,
		EndedAt:    endedAt,
	}, nil
}

func normalizeArguments(args any) any {
	switch v := args.(type) {
	case nil:
		return map[string]any{}
	case json.RawMessage:
		trimmed := bytes.TrimSpace(v)
		if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
			return map[string]any{}
		}
		return json.RawMessage(trimmed)
	default:
		return args
	}
}

func normalizeError(err error, tracker *callTracker) error {
	if err == nil {
		return nil
	}
	if tracker != nil {
		if tracker.stateful.Load() {
			return ErrStatefulUpstream
		}
		if tracker.tooLarge.Load() {
			return ErrResponseTooLarge
		}
		if tracker.keyMissing.Load() {
			return ErrUpstreamKeyMissing
		}
	}
	switch {
	case errors.Is(err, ErrStatefulUpstream):
		return ErrStatefulUpstream
	case errors.Is(err, ErrResponseTooLarge):
		return ErrResponseTooLarge
	case errors.Is(err, ErrUpstreamKeyMissing):
		return ErrUpstreamKeyMissing
	case errors.Is(err, ErrCrossOriginRedirect):
		return ErrCrossOriginRedirect
	case errors.Is(err, ErrRedirectNotAllowed):
		return ErrRedirectNotAllowed
	default:
		return err
	}
}

func shouldInvalidateSession(err error, tracker *callTracker) bool {
	if err == nil {
		return false
	}
	if tracker != nil && (tracker.tooLarge.Load() || tracker.stateful.Load()) {
		return true
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || errors.Is(err, ErrUpstreamKeyMissing) {
		return false
	}
	if tracker != nil && isTransientHTTPStatus(tracker.getHTTPStatus()) {
		return false
	}
	if _, ok := errors.AsType[*jsonrpc.Error](err); ok {
		return false
	}
	return true
}

// isTransientHTTPStatus mirrors the MCP SDK's non-connection-breaking HTTP
// status codes so single-request overload responses (429/500/502/503/504) keep
// the healthy shared stateless session intact.
func isTransientHTTPStatus(code int) bool {
	switch code {
	case http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

func cloneTool(raw *mcp.Tool, qualifiedName string) (*mcp.Tool, int) {
	cp := &mcp.Tool{
		Name:        qualifiedName,
		Title:       raw.Title,
		Description: raw.Description,
		InputSchema: normalizeInputSchema(raw.InputSchema),
	}
	if raw.Annotations != nil {
		ann := *raw.Annotations
		cp.Annotations = &ann
	}
	if raw.OutputSchema != nil {
		if encoded, err := json.Marshal(raw.OutputSchema); err == nil && json.Valid(encoded) {
			cp.OutputSchema = json.RawMessage(encoded)
		}
	}
	if len(raw.Icons) > 0 {
		cp.Icons = slices.Clone(raw.Icons)
	}
	encoded, err := json.Marshal(cp)
	if err != nil {
		return cp, len(qualifiedName) + len(cp.Description)
	}
	return cp, len(encoded)
}

func normalizeInputSchema(raw any) json.RawMessage {
	const emptyObjectSchema = `{"type":"object","properties":{}}`
	if raw == nil {
		return json.RawMessage(emptyObjectSchema)
	}
	encoded, err := json.Marshal(raw)
	if err != nil {
		return json.RawMessage(emptyObjectSchema)
	}
	var obj map[string]any
	if err := json.Unmarshal(encoded, &obj); err != nil || obj == nil {
		return json.RawMessage(emptyObjectSchema)
	}
	if typ, _ := obj["type"].(string); typ != "object" {
		obj["type"] = "object"
		if reencoded, err := json.Marshal(obj); err == nil {
			return json.RawMessage(reencoded)
		}
		return json.RawMessage(emptyObjectSchema)
	}
	return json.RawMessage(encoded)
}
