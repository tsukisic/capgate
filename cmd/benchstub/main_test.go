package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/healthprobe"
)

func TestHealthzAndStatsReset(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(newStubServer(stubConfig{chunks: 2, promptTokens: 10, completionTokens: 5}))
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("healthz status = %d, want 200", resp.StatusCode)
	}
	if err := healthprobe.Probe(context.Background(), srv.URL+"/healthz"); err != nil {
		t.Fatalf("healthprobe.Probe failed: %v", err)
	}

	// Trigger concurrent requests to verify peak_in_flight tracking.
	const concurrency = 4
	var wg sync.WaitGroup
	for range concurrency {
		wg.Go(func() {
			req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"m","stream":false}`))
			req.Header.Set("X-Bench-Delay-Ms", "80")
			r, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Errorf("request failed: %v", err)
				return
			}
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
		})
	}
	wg.Wait()

	stats := getStats(t, srv.URL)
	if stats.InFlight != 0 {
		t.Fatalf("in_flight = %d, want 0", stats.InFlight)
	}
	if stats.TotalRequests != concurrency {
		t.Fatalf("total_requests = %d, want %d", stats.TotalRequests, concurrency)
	}
	if stats.PeakInFlight < 2 || stats.PeakInFlight > concurrency {
		t.Fatalf("peak_in_flight = %d, want in [2, %d]", stats.PeakInFlight, concurrency)
	}

	resetResp, err := http.Post(srv.URL+"/stats/reset", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = resetResp.Body.Close()
	if resetResp.StatusCode != http.StatusOK {
		t.Fatalf("reset status = %d, want 200", resetResp.StatusCode)
	}
	afterReset := getStats(t, srv.URL)
	if afterReset.PeakInFlight != 0 || afterReset.TotalRequests != 0 {
		t.Fatalf("stats after reset = %+v, want zeroed", afterReset)
	}
}

func TestChatCompletionsNonStreamingAndStreaming(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(newStubServer(stubConfig{
		chunks:           3,
		promptTokens:     120,
		completionTokens: 45,
	}))
	defer srv.Close()

	// Non-streaming
	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"chat-test","stream":false}`))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	var nonStream struct {
		Object  string `json:"object"`
		Model   string `json:"model"`
		Choices []struct {
			FinishReason string `json:"finish_reason"`
			Message      struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
		Usage struct {
			PromptTokens     int64 `json:"prompt_tokens"`
			CompletionTokens int64 `json:"completion_tokens"`
			TotalTokens      int64 `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&nonStream); err != nil {
		t.Fatal(err)
	}
	if nonStream.Object != "chat.completion" || nonStream.Model != "chat-test" {
		t.Fatalf("unexpected non-stream meta: %+v", nonStream)
	}
	if len(nonStream.Choices) != 1 || nonStream.Choices[0].FinishReason != "stop" || nonStream.Choices[0].Message.Content != "chunk-0 chunk-1 chunk-2 " {
		t.Fatalf("unexpected choices: %+v", nonStream.Choices)
	}
	if nonStream.Usage.PromptTokens != 120 || nonStream.Usage.CompletionTokens != 45 || nonStream.Usage.TotalTokens != 165 {
		t.Fatalf("unexpected usage: %+v", nonStream.Usage)
	}

	// Streaming with header overrides
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"chat-stream","stream":true}`))
	req.Header.Set("X-Bench-Delay-Ms", "20")
	req.Header.Set("X-Bench-Chunk-Interval-Ms", "10")
	req.Header.Set("X-Bench-Chunks", "2")
	start := time.Now()
	sResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sResp.Body.Close() }()
	if sResp.StatusCode != http.StatusOK {
		t.Fatalf("stream status = %d, want 200", sResp.StatusCode)
	}
	var gotContent strings.Builder
	var sawStop, sawUsage, sawDone bool
	scanner := bufio.NewScanner(sResp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		data, ok := strings.CutPrefix(line, "data: ")
		if !ok {
			continue
		}
		if data == "[DONE]" {
			sawDone = true
			break
		}
		var frame struct {
			Choices []struct {
				Delta struct {
					Content string `json:"content"`
				} `json:"delta"`
				FinishReason *string `json:"finish_reason"`
			} `json:"choices"`
			Usage *struct {
				PromptTokens     int64 `json:"prompt_tokens"`
				CompletionTokens int64 `json:"completion_tokens"`
			} `json:"usage"`
		}
		if err := json.Unmarshal([]byte(data), &frame); err != nil {
			t.Fatalf("unmarshal frame %q: %v", data, err)
		}
		if len(frame.Choices) > 0 {
			gotContent.WriteString(frame.Choices[0].Delta.Content)
			if frame.Choices[0].FinishReason != nil && *frame.Choices[0].FinishReason == "stop" {
				sawStop = true
			}
		}
		if frame.Usage != nil && frame.Usage.PromptTokens == 120 && frame.Usage.CompletionTokens == 45 {
			sawUsage = true
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	if elapsed < 25*time.Millisecond {
		t.Fatalf("elapsed = %v, expected >= 25ms with delay/interval overrides", elapsed)
	}
	if gotContent.String() != "chunk-0 chunk-1 " || !sawStop || !sawUsage || !sawDone {
		t.Fatalf("content=%q sawStop=%v sawUsage=%v sawDone=%v", gotContent.String(), sawStop, sawUsage, sawDone)
	}
}

func TestResponsesNonStreamingAndStreaming(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(newStubServer(stubConfig{
		chunks:           2,
		promptTokens:     88,
		completionTokens: 22,
	}))
	defer srv.Close()

	// Non-streaming
	resp, err := http.Post(srv.URL+"/v1/responses", "application/json", strings.NewReader(`{"model":"resp-test","input":"hi","stream":false}`))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var nonStream struct {
		Object string `json:"object"`
		Status string `json:"status"`
		Output []struct {
			Type    string `json:"type"`
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		} `json:"output"`
		Usage struct {
			InputTokens  int64 `json:"input_tokens"`
			OutputTokens int64 `json:"output_tokens"`
			TotalTokens  int64 `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&nonStream); err != nil {
		t.Fatal(err)
	}
	if nonStream.Object != "response" || nonStream.Status != "completed" {
		t.Fatalf("unexpected meta: %+v", nonStream)
	}
	if len(nonStream.Output) != 1 || len(nonStream.Output[0].Content) != 1 || nonStream.Output[0].Content[0].Text != "chunk-0 chunk-1 " {
		t.Fatalf("unexpected output: %+v", nonStream.Output)
	}
	if nonStream.Usage.InputTokens != 88 || nonStream.Usage.OutputTokens != 22 || nonStream.Usage.TotalTokens != 110 {
		t.Fatalf("unexpected usage: %+v", nonStream.Usage)
	}

	// Streaming
	sResp, err := http.Post(srv.URL+"/v1/responses", "application/json", strings.NewReader(`{"model":"resp-stream","input":"hi","stream":true}`))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sResp.Body.Close() }()
	var events []string
	var deltaText strings.Builder
	var completedInput, completedOutput int64
	scanner := bufio.NewScanner(sResp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		data, ok := strings.CutPrefix(line, "data: ")
		if !ok {
			continue
		}
		var ev struct {
			Type     string `json:"type"`
			Delta    string `json:"delta"`
			Response struct {
				Usage struct {
					InputTokens  int64 `json:"input_tokens"`
					OutputTokens int64 `json:"output_tokens"`
				} `json:"usage"`
			} `json:"response"`
		}
		if err := json.Unmarshal([]byte(data), &ev); err != nil {
			t.Fatal(err)
		}
		events = append(events, ev.Type)
		if ev.Type == "response.output_text.delta" {
			deltaText.WriteString(ev.Delta)
		}
		if ev.Type == "response.completed" {
			completedInput = ev.Response.Usage.InputTokens
			completedOutput = ev.Response.Usage.OutputTokens
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"response.created", "response.in_progress", "response.output_text.delta", "response.completed"} {
		if !slices.Contains(events, want) {
			t.Fatalf("missing event %q in %v", want, events)
		}
	}
	if deltaText.String() != "chunk-0 chunk-1 " || completedInput != 88 || completedOutput != 22 {
		t.Fatalf("delta=%q usage=(%d,%d)", deltaText.String(), completedInput, completedOutput)
	}
}

func TestEmbeddingsAndRerankAndPathPrefixOverride(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(newStubServer(stubConfig{
		chunks:           2,
		promptTokens:     64,
		completionTokens: 10,
	}))
	defer srv.Close()

	// Embeddings with array input and path-prefix delay override
	start := time.Now()
	embResp, err := http.Post(srv.URL+"/delay/25/v1/embeddings", "application/json", strings.NewReader(`{"model":"embed-m","input":["a","b"]}`))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = embResp.Body.Close() }()
	if time.Since(start) < 20*time.Millisecond {
		t.Fatalf("expected >= 20ms delay from path prefix")
	}
	var emb struct {
		Object string `json:"object"`
		Data   []struct {
			Index     int       `json:"index"`
			Embedding []float64 `json:"embedding"`
		} `json:"data"`
		Usage struct {
			PromptTokens int64 `json:"prompt_tokens"`
			TotalTokens  int64 `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.NewDecoder(embResp.Body).Decode(&emb); err != nil {
		t.Fatal(err)
	}
	if emb.Object != "list" || len(emb.Data) != 2 || len(emb.Data[0].Embedding) == 0 || emb.Usage.PromptTokens != 64 {
		t.Fatalf("unexpected embedding response: %+v", emb)
	}

	// Rerank with top_n
	rrResp, err := http.Post(srv.URL+"/v1/rerank", "application/json", strings.NewReader(`{"model":"rerank-m","query":"q","documents":["d0","d1","d2"],"top_n":2}`))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rrResp.Body.Close() }()
	var rr struct {
		Results []struct {
			Index          int     `json:"index"`
			RelevanceScore float64 `json:"relevance_score"`
		} `json:"results"`
	}
	if err := json.NewDecoder(rrResp.Body).Decode(&rr); err != nil {
		t.Fatal(err)
	}
	if len(rr.Results) != 2 || rr.Results[0].Index != 0 || rr.Results[1].Index != 1 || rr.Results[0].RelevanceScore <= rr.Results[1].RelevanceScore {
		t.Fatalf("unexpected rerank response: %+v", rr)
	}
}

func TestClientCancellationReleasesInFlight(t *testing.T) {
	t.Parallel()
	stub := newStubServer(stubConfig{firstByteDelay: 2 * time.Second, chunks: 4})
	srv := httptest.NewServer(stub)
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v1/chat/completions", bytes.NewReader([]byte(`{"model":"m","stream":true}`)))
	resp, err := http.DefaultClient.Do(req)
	if err == nil {
		_ = resp.Body.Close()
		t.Fatal("expected context deadline error")
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if stub.stats().InFlight == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("in_flight did not drop to 0 after cancel: %+v", stub.stats())
}

func getStats(t *testing.T, baseURL string) statsResponse {
	t.Helper()
	resp, err := http.Get(baseURL + "/stats")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var s statsResponse
	if err := json.NewDecoder(resp.Body).Decode(&s); err != nil {
		t.Fatal(err)
	}
	return s
}
