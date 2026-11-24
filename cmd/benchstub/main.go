package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

type stubConfig struct {
	firstByteDelay   time.Duration
	chunkInterval    time.Duration
	chunks           int
	promptTokens     int64
	completionTokens int64
}

type stubServer struct {
	cfg           stubConfig
	inFlight      atomic.Int64
	peakInFlight  atomic.Int64
	totalRequests atomic.Int64
	reqSeq        atomic.Int64
}

type statsResponse struct {
	InFlight      int64 `json:"in_flight"`
	PeakInFlight  int64 `json:"peak_in_flight"`
	TotalRequests int64 `json:"total_requests"`
}

func newStubServer(cfg stubConfig) *stubServer {
	if cfg.chunks < 1 {
		cfg.chunks = 1
	}
	return &stubServer{cfg: cfg}
}

func (s *stubServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/healthz":
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok\n")
		return
	case "/stats":
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		writeJSON(w, http.StatusOK, s.stats())
		return
	case "/stats/reset":
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		s.peakInFlight.Store(0)
		s.totalRequests.Store(0)
		writeJSON(w, http.StatusOK, s.stats())
		return
	}

	path, cfg, ok := parsePathOverrides(r.URL.Path, s.cfg)
	if !ok {
		http.Error(w, "invalid delay path prefix", http.StatusBadRequest)
		return
	}
	cfg, err := applyHeaderOverrides(r.Header, cfg)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	var handler func(http.ResponseWriter, *http.Request, stubConfig)
	switch path {
	case "/v1/chat/completions":
		handler = s.handleChatCompletions
	case "/v1/responses":
		handler = s.handleResponses
	case "/v1/embeddings":
		handler = s.handleEmbeddings
	case "/v1/rerank":
		handler = s.handleRerank
	default:
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	cur := s.inFlight.Add(1)
	s.totalRequests.Add(1)
	for {
		peak := s.peakInFlight.Load()
		if cur <= peak || s.peakInFlight.CompareAndSwap(peak, cur) {
			break
		}
	}
	defer s.inFlight.Add(-1)

	handler(w, r, cfg)
}

func (s *stubServer) stats() statsResponse {
	return statsResponse{
		InFlight:      s.inFlight.Load(),
		PeakInFlight:  s.peakInFlight.Load(),
		TotalRequests: s.totalRequests.Load(),
	}
}

func (s *stubServer) handleChatCompletions(w http.ResponseWriter, r *http.Request, cfg stubConfig) {
	var req struct {
		Model  string `json:"model"`
		Stream bool   `json:"stream"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	if req.Model == "" {
		req.Model = "bench-chat"
	}
	if !sleepCtx(r.Context(), cfg.firstByteDelay) {
		return
	}
	id := fmt.Sprintf("chatcmpl-bench-%d", s.reqSeq.Add(1))
	created := time.Now().Unix()
	usage := map[string]int64{
		"prompt_tokens":     cfg.promptTokens,
		"completion_tokens": cfg.completionTokens,
		"total_tokens":      cfg.promptTokens + cfg.completionTokens,
	}

	if !req.Stream {
		writeJSON(w, http.StatusOK, map[string]any{
			"id":      id,
			"object":  "chat.completion",
			"created": created,
			"model":   req.Model,
			"choices": []map[string]any{{
				"index":         0,
				"message":       map[string]string{"role": "assistant", "content": buildText(cfg.chunks)},
				"finish_reason": "stop",
			}},
			"usage": usage,
		})
		return
	}

	rc := beginSSE(w)
	for i := range cfg.chunks {
		if i > 0 && !sleepCtx(r.Context(), cfg.chunkInterval) {
			return
		}
		delta := map[string]string{"content": chunkText(i)}
		if i == 0 {
			delta["role"] = "assistant"
		}
		if !writeSSEJSON(w, rc, "", map[string]any{
			"id":      id,
			"object":  "chat.completion.chunk",
			"created": created,
			"model":   req.Model,
			"choices": []map[string]any{{"index": 0, "delta": delta, "finish_reason": nil}},
		}) {
			return
		}
	}
	if !writeSSEJSON(w, rc, "", map[string]any{
		"id":      id,
		"object":  "chat.completion.chunk",
		"created": created,
		"model":   req.Model,
		"choices": []map[string]any{{"index": 0, "delta": map[string]any{}, "finish_reason": "stop"}},
	}) {
		return
	}
	if !writeSSEJSON(w, rc, "", map[string]any{
		"id":      id,
		"object":  "chat.completion.chunk",
		"created": created,
		"model":   req.Model,
		"choices": []any{},
		"usage":   usage,
	}) {
		return
	}
	_, _ = io.WriteString(w, "data: [DONE]\n\n")
	_ = rc.Flush()
}

func (s *stubServer) handleResponses(w http.ResponseWriter, r *http.Request, cfg stubConfig) {
	var req struct {
		Model  string `json:"model"`
		Stream bool   `json:"stream"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	if req.Model == "" {
		req.Model = "bench-responses"
	}
	if !sleepCtx(r.Context(), cfg.firstByteDelay) {
		return
	}
	respID := fmt.Sprintf("resp_bench_%d", s.reqSeq.Add(1))
	itemID := respID + "_item_0"
	created := time.Now().Unix()
	fullText := buildText(cfg.chunks)
	usage := map[string]int64{
		"input_tokens":  cfg.promptTokens,
		"output_tokens": cfg.completionTokens,
		"total_tokens":  cfg.promptTokens + cfg.completionTokens,
	}
	completedItem := map[string]any{
		"id":     itemID,
		"type":   "message",
		"status": "completed",
		"role":   "assistant",
		"content": []map[string]any{{
			"type":        "output_text",
			"text":        fullText,
			"annotations": []any{},
		}},
	}
	completedResp := map[string]any{
		"id":         respID,
		"object":     "response",
		"created_at": created,
		"model":      req.Model,
		"status":     "completed",
		"output":     []any{completedItem},
		"usage":      usage,
	}

	if !req.Stream {
		writeJSON(w, http.StatusOK, completedResp)
		return
	}

	rc := beginSSE(w)
	seq := 0
	send := func(eventType string, payload map[string]any) bool {
		payload["type"] = eventType
		payload["sequence_number"] = seq
		seq++
		return writeSSEJSON(w, rc, eventType, payload)
	}
	inProgressResp := map[string]any{
		"id":         respID,
		"object":     "response",
		"created_at": created,
		"model":      req.Model,
		"status":     "in_progress",
		"output":     []any{},
	}
	if !send("response.created", map[string]any{"response": inProgressResp}) ||
		!send("response.in_progress", map[string]any{"response": inProgressResp}) {
		return
	}
	if !send("response.output_item.added", map[string]any{
		"output_index": 0,
		"item": map[string]any{
			"id": itemID, "type": "message", "status": "in_progress", "role": "assistant", "content": []any{},
		},
	}) || !send("response.content_part.added", map[string]any{
		"item_id": itemID, "output_index": 0, "content_index": 0,
		"part": map[string]any{"type": "output_text", "text": "", "annotations": []any{}},
	}) {
		return
	}
	for i := range cfg.chunks {
		if i > 0 && !sleepCtx(r.Context(), cfg.chunkInterval) {
			return
		}
		if !send("response.output_text.delta", map[string]any{
			"item_id": itemID, "output_index": 0, "content_index": 0, "delta": chunkText(i),
		}) {
			return
		}
	}
	if !send("response.output_text.done", map[string]any{
		"item_id": itemID, "output_index": 0, "content_index": 0, "text": fullText,
	}) || !send("response.content_part.done", map[string]any{
		"item_id": itemID, "output_index": 0, "content_index": 0,
		"part": map[string]any{"type": "output_text", "text": fullText, "annotations": []any{}},
	}) || !send("response.output_item.done", map[string]any{
		"output_index": 0, "item": completedItem,
	}) {
		return
	}
	_ = send("response.completed", map[string]any{"response": completedResp})
}

func (s *stubServer) handleEmbeddings(w http.ResponseWriter, r *http.Request, cfg stubConfig) {
	var req struct {
		Model string          `json:"model"`
		Input json.RawMessage `json:"input"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	if req.Model == "" {
		req.Model = "bench-embed"
	}
	count := 1
	var inputs []json.RawMessage
	if json.Unmarshal(req.Input, &inputs) == nil && len(inputs) > 0 {
		count = len(inputs)
	}
	if !sleepCtx(r.Context(), cfg.firstByteDelay) {
		return
	}
	data := make([]map[string]any, count)
	for i := range count {
		data[i] = map[string]any{
			"object":    "embedding",
			"index":     i,
			"embedding": []float64{0.1, 0.2, 0.3, 0.4},
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"object": "list",
		"model":  req.Model,
		"data":   data,
		"usage": map[string]int64{
			"prompt_tokens": cfg.promptTokens,
			"total_tokens":  cfg.promptTokens,
		},
	})
}

func (s *stubServer) handleRerank(w http.ResponseWriter, r *http.Request, cfg stubConfig) {
	var req struct {
		Model     string   `json:"model"`
		Query     string   `json:"query"`
		Documents []string `json:"documents"`
		TopN      *int     `json:"top_n"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	if len(req.Documents) == 0 {
		http.Error(w, "documents required", http.StatusBadRequest)
		return
	}
	n := len(req.Documents)
	if req.TopN != nil && *req.TopN > 0 && *req.TopN < n {
		n = *req.TopN
	}
	if !sleepCtx(r.Context(), cfg.firstByteDelay) {
		return
	}
	results := make([]map[string]any, n)
	for i := range n {
		score := max(1.0-float64(i)*0.01, 0.01)
		results[i] = map[string]any{"index": i, "relevance_score": score}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"model":   req.Model,
		"results": results,
		"usage": map[string]int64{
			"prompt_tokens": cfg.promptTokens,
			"total_tokens":  cfg.promptTokens,
		},
	})
}

// parsePathOverrides supports optional /delay/<ms>/v1/... or /delay/<ms>/<intervalMs>/<chunks>/v1/...
// prefixes so callers routed behind the gateway can select latency profiles without custom headers.
func parsePathOverrides(path string, base stubConfig) (string, stubConfig, bool) {
	rest, found := strings.CutPrefix(path, "/delay/")
	if !found {
		return path, base, true
	}
	prefix, suffix, ok := strings.Cut(rest, "/v1/")
	if !ok {
		return "", base, false
	}
	parts := strings.Split(prefix, "/")
	if len(parts) != 1 && len(parts) != 3 {
		return "", base, false
	}
	delayMs, err := strconv.Atoi(parts[0])
	if err != nil || delayMs < 0 {
		return "", base, false
	}
	base.firstByteDelay = time.Duration(delayMs) * time.Millisecond
	if len(parts) == 3 {
		intervalMs, err := strconv.Atoi(parts[1])
		if err != nil || intervalMs < 0 {
			return "", base, false
		}
		chunks, err := strconv.Atoi(parts[2])
		if err != nil || chunks < 1 {
			return "", base, false
		}
		base.chunkInterval = time.Duration(intervalMs) * time.Millisecond
		base.chunks = chunks
	}
	return "/v1/" + suffix, base, true
}

func applyHeaderOverrides(h http.Header, cfg stubConfig) (stubConfig, error) {
	if raw := strings.TrimSpace(h.Get("X-Bench-Delay-Ms")); raw != "" {
		ms, err := strconv.Atoi(raw)
		if err != nil || ms < 0 {
			return cfg, fmt.Errorf("invalid X-Bench-Delay-Ms: %q", raw)
		}
		cfg.firstByteDelay = time.Duration(ms) * time.Millisecond
	}
	if raw := strings.TrimSpace(h.Get("X-Bench-Chunk-Interval-Ms")); raw != "" {
		ms, err := strconv.Atoi(raw)
		if err != nil || ms < 0 {
			return cfg, fmt.Errorf("invalid X-Bench-Chunk-Interval-Ms: %q", raw)
		}
		cfg.chunkInterval = time.Duration(ms) * time.Millisecond
	}
	if raw := strings.TrimSpace(h.Get("X-Bench-Chunks")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			return cfg, fmt.Errorf("invalid X-Bench-Chunks: %q", raw)
		}
		cfg.chunks = n
	}
	return cfg, nil
}

func chunkText(i int) string {
	return fmt.Sprintf("chunk-%d ", i)
}

func buildText(chunks int) string {
	var b strings.Builder
	for i := range chunks {
		b.WriteString(chunkText(i))
	}
	return b.String()
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func beginSSE(w http.ResponseWriter) *http.ResponseController {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	return http.NewResponseController(w)
}

func writeSSEJSON(w http.ResponseWriter, rc *http.ResponseController, event string, payload any) bool {
	body, err := json.Marshal(payload)
	if err != nil {
		return false
	}
	if event != "" {
		if _, err := fmt.Fprintf(w, "event: %s\n", event); err != nil {
			return false
		}
	}
	if _, err := fmt.Fprintf(w, "data: %s\n\n", body); err != nil {
		return false
	}
	return rc.Flush() == nil
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func envString(name, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(name)); v != "" {
		return v
	}
	return fallback
}

func envDuration(name string, fallback time.Duration) time.Duration {
	if raw := strings.TrimSpace(os.Getenv(name)); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil {
			return d
		}
	}
	return fallback
}

func envInt(name string, fallback int) int {
	if raw := strings.TrimSpace(os.Getenv(name)); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil {
			return n
		}
	}
	return fallback
}

func probeHealth(ctx context.Context, rawURL string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	return nil
}

func main() {
	listen := flag.String("listen", envString("BENCHSTUB_LISTEN", ":19090"), "listen address")
	firstByteDelay := flag.Duration("first-byte-delay", envDuration("BENCHSTUB_FIRST_BYTE_DELAY", 0), "delay before first response byte")
	chunkInterval := flag.Duration("chunk-interval", envDuration("BENCHSTUB_CHUNK_INTERVAL", 0), "delay between streamed chunks")
	chunks := flag.Int("chunks", envInt("BENCHSTUB_CHUNKS", 4), "number of streamed chunks")
	promptTokens := flag.Int("prompt-tokens", envInt("BENCHSTUB_PROMPT_TOKENS", 100), "reported prompt/input tokens")
	completionTokens := flag.Int("completion-tokens", envInt("BENCHSTUB_COMPLETION_TOKENS", 40), "reported completion/output tokens")
	healthcheckURL := flag.String("healthcheck-url", "", "probe HTTP URL and exit 0 on 200")
	flag.Parse()

	if *healthcheckURL != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err := probeHealth(ctx, *healthcheckURL)
		cancel()
		if err != nil {
			os.Exit(1)
		}
		return
	}

	stub := newStubServer(stubConfig{
		firstByteDelay:   *firstByteDelay,
		chunkInterval:    *chunkInterval,
		chunks:           *chunks,
		promptTokens:     int64(*promptTokens),
		completionTokens: int64(*completionTokens),
	})
	srv := &http.Server{
		Addr:              *listen,
		Handler:           stub,
		ReadHeaderTimeout: 5 * time.Second,
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
	log.Printf("benchstub listening on %s", *listen)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("benchstub failed: %v", err)
	}
}
