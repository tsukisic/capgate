// Package proxy forwards Chat Completions and returns accounting observations.
package proxy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/tsukisic/gateway/internal/call"
	"github.com/tsukisic/gateway/internal/protocol/chat"
	"github.com/tsukisic/gateway/internal/protocol/ir"
	"github.com/tsukisic/gateway/internal/route"
)

const (
	ResponseHeaderTimeout = 60 * time.Second
	StreamIdleTimeout     = 120 * time.Second
	MaxSSELineBytes       = 8 * 1024 * 1024
)

type Proxy struct{ client *http.Client }

func New() *Proxy {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.ResponseHeaderTimeout = ResponseHeaderTimeout
	return &Proxy{client: &http.Client{
		Transport: transport,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}}
}

// Forward owns the upstream connection until the response has completed.
// The caller can persist Outcome after Forward returns, even after cancellation.
func (p *Proxy) Forward(w http.ResponseWriter, r *http.Request, c call.Call, candidate route.Candidate, body []byte) (out call.Outcome) {
	a := call.Attempt{
		Upstream:  candidate.Upstream.ID,
		Model:     candidate.Model,
		Protocol:  candidate.Upstream.Protocol,
		StartedAt: time.Now(),
		Status:    call.StatusUpstreamError,
	}
	defer func() {
		if errors.Is(context.Cause(r.Context()), call.ErrShutdown) {
			a.Status = call.StatusBrokenStream
		} else if errors.Is(r.Context().Err(), context.DeadlineExceeded) {
			a.Status = call.StatusRequestTimeout
		} else if r.Context().Err() != nil {
			a.Status = call.StatusClientCanceled
		}
		a.EndedAt = time.Now()
		out = call.Outcome{
			Status:      a.Status,
			Usage:       a.Usage,
			FirstByteAt: a.FirstByteAt,
			EndedAt:     a.EndedAt,
			Attempts:    []call.Attempt{a},
		}
	}()
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	req, status := newUpstreamRequest(ctx, candidate, body)
	if status != "" {
		a.Status = status
		WriteError(w, http.StatusBadGateway, string(status))
		return
	}
	resp, err := p.client.Do(req)
	if err != nil {
		WriteError(w, 502, string(call.StatusUpstreamError))
		return
	}
	defer func() { _ = resp.Body.Close() }()
	a.HTTPStatus = resp.StatusCode
	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	w.WriteHeader(resp.StatusCode)
	reader := resp.Body
	if resp.StatusCode < 200 || resp.StatusCode >= 300 || !c.Stream {
		a.Status = copyBody(w, reader, resp.StatusCode, &a)
	} else {
		a.Status = copyStream(w, reader, cancel, &a)
	}
	return
}

func newUpstreamRequest(ctx context.Context, candidate route.Candidate, body []byte) (*http.Request, call.Status) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(candidate.Upstream.BaseURL, "/")+"/chat/completions", bytes.NewReader(body))
	if err != nil {
		return nil, call.StatusUpstreamError
	}
	key := os.Getenv(candidate.Upstream.APIKeyEnv)
	if key == "" {
		return nil, call.StatusUpstreamKeyMissing
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+key)
	return req, ""
}

func copyBody(w http.ResponseWriter, reader io.Reader, status int, a *call.Attempt) call.Status {
	data, readErr := io.ReadAll(reader)
	if _, err := w.Write(data); err != nil {
		return call.StatusClientWriteError
	}
	observer := newObserver(a)
	_ = observer.decoder.Decode(data, false, observer.emit)
	if readErr != nil || status < 200 || status >= 300 {
		return call.StatusUpstreamError
	}
	return call.StatusSucceeded
}

func copyStream(w http.ResponseWriter, reader io.Reader, cancel context.CancelFunc, a *call.Attempt) call.Status {
	idle := newIdleTimer(cancel)
	defer idle.stop()
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 64*1024), MaxSSELineBytes+3)
	scanner.Split(sseLine)
	done := false
	observer := newObserver(a)
	var frameData [][]byte
	for scanner.Scan() {
		idle.reset()
		rawLine := scanner.Bytes()
		line := bytes.TrimSuffix(bytes.TrimSuffix(rawLine, []byte("\n")), []byte("\r"))
		if len(line) > MaxSSELineBytes {
			return call.StatusSSELineTooLarge
		}
		if bytes.HasPrefix(line, []byte("data:")) {
			data := bytes.TrimSpace(bytes.TrimPrefix(line, []byte("data:")))
			if bytes.Equal(data, []byte("[DONE]")) {
				done = true
			} else {
				frameData = append(frameData, bytes.Clone(data))
			}
		}
		if _, err := w.Write(rawLine); err != nil {
			return call.StatusClientWriteError
		}
		if len(line) == 0 {
			if len(frameData) > 0 {
				_ = observer.decoder.Decode(bytes.Join(frameData, []byte("\n")), true, observer.emit)
				frameData = nil
			}
			if err := http.NewResponseController(w).Flush(); err != nil {
				return call.StatusClientWriteError
			}
			if done {
				return call.StatusSucceeded
			}
		}
	}
	if errors.Is(scanner.Err(), bufio.ErrTooLong) {
		return call.StatusSSELineTooLarge
	}
	if idle.expired() {
		return call.StatusUpstreamIdleTimeout
	}
	return call.StatusBrokenStream
}

// idleTimer serializes expiry and reset so a late reset cannot revive a timed-out stream.
type idleTimer struct {
	mu       sync.Mutex
	timer    *time.Timer
	timedOut bool
}

func newIdleTimer(cancel context.CancelFunc) *idleTimer {
	idle := &idleTimer{}
	idle.timer = time.AfterFunc(StreamIdleTimeout, func() {
		idle.mu.Lock()
		defer idle.mu.Unlock()
		idle.timedOut = true
		cancel()
	})
	return idle
}
func (idle *idleTimer) reset() {
	idle.mu.Lock()
	defer idle.mu.Unlock()
	if !idle.timedOut {
		idle.timer.Reset(StreamIdleTimeout)
	}
}
func (idle *idleTimer) expired() bool {
	idle.mu.Lock()
	defer idle.mu.Unlock()
	return idle.timedOut
}
func (idle *idleTimer) stop() { idle.timer.Stop() }

type observer struct {
	decoder chat.Decoder
	emit    func(ir.Event)
}

func newObserver(a *call.Attempt) *observer {
	return &observer{emit: func(e ir.Event) {
		switch e.Kind {
		case ir.TextDelta, ir.ReasoningDelta, ir.ToolCallStart:
			if a.FirstByteAt == nil {
				now := time.Now()
				a.FirstByteAt = &now
			}
		case ir.UsageEvent:
			a.Usage = &call.Usage{PromptTokens: e.Usage.InputTokens, CompletionTokens: e.Usage.OutputTokens, TotalTokens: e.Usage.TotalTokens}
		}
	}}
}
func WriteError(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"message": code, "type": "gateway_error", "code": code}})
}

// sseLine retains delimiters so CRLF and LF upstream frames keep their bytes.
func sseLine(data []byte, atEOF bool) (int, []byte, error) {
	if i := bytes.IndexByte(data, '\n'); i >= 0 {
		return i + 1, data[:i+1], nil
	}
	if atEOF && len(data) > 0 {
		return len(data), data, nil
	}
	return 0, nil, nil
}
