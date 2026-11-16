// Package proxy forwards Chat Completions and returns accounting observations.
package proxy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/tsukisic/gateway/internal/call"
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
	return &Proxy{client: &http.Client{Transport: transport, CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }}}
}

// Forward owns the upstream connection until the response has completed.
// The caller can persist Outcome after Forward returns, even after cancellation.
func (p *Proxy) Forward(w http.ResponseWriter, r *http.Request, c call.Call, candidate route.Candidate, body []byte) (out call.Outcome) {
	a := call.Attempt{Upstream: candidate.Upstream.ID, Model: candidate.Model, Protocol: candidate.Upstream.Protocol, StartedAt: time.Now(), Status: "upstream_error"}
	defer func() {
		if r.Context().Err() != nil {
			a.Status = "client_canceled"
		}
		a.EndedAt = time.Now()
		out = call.Outcome{Status: a.Status, Usage: a.Usage, FirstByteAt: a.FirstByteAt, EndedAt: a.EndedAt, Attempts: []call.Attempt{a}}
	}()
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(candidate.Upstream.BaseURL, "/")+"/chat/completions", bytes.NewReader(body))
	if err != nil {
		WriteError(w, 502, "upstream_error")
		return
	}
	req.Header.Set("Content-Type", "application/json")
	key := os.Getenv(candidate.Upstream.APIKeyEnv)
	if key == "" {
		WriteError(w, 502, "upstream_key_missing")
		return
	}
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := p.client.Do(req)
	if err != nil {
		WriteError(w, 502, "upstream_error")
		return
	}
	defer func() { _ = resp.Body.Close() }()
	a.HTTPStatus = resp.StatusCode
	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	w.WriteHeader(resp.StatusCode)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 || !c.Stream {
		data, readErr := io.ReadAll(&firstByteReader{Reader: resp.Body, attempt: &a})
		if _, err = w.Write(data); err != nil {
			a.Status = "client_write_error"
			return
		}
		observe(data, &a)
		if readErr == nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
			a.Status = "succeeded"
		}
		return
	}
	// The timer cancels the request even while a read is blocked. Reset and expiry
	// share a lock, so a late reset cannot revive an expired stream.
	var mu sync.Mutex
	expired := false
	timer := time.AfterFunc(StreamIdleTimeout, func() { mu.Lock(); defer mu.Unlock(); expired = true; cancel() })
	defer timer.Stop()
	scanner := bufio.NewScanner(&firstByteReader{Reader: resp.Body, attempt: &a})
	scanner.Buffer(make([]byte, 64*1024), MaxSSELineBytes+3)
	scanner.Split(sseLine)
	done := false
	for scanner.Scan() {
		mu.Lock()
		if !expired {
			timer.Reset(StreamIdleTimeout)
		}
		mu.Unlock()
		rawLine := scanner.Bytes()
		line := bytes.TrimSuffix(bytes.TrimSuffix(rawLine, []byte("\n")), []byte("\r"))
		if len(line) > MaxSSELineBytes {
			a.Status = "sse_line_too_large"
			return
		}
		if bytes.HasPrefix(line, []byte("data:")) {
			data := bytes.TrimSpace(bytes.TrimPrefix(line, []byte("data:")))
			if bytes.Equal(data, []byte("[DONE]")) {
				done = true
			} else {
				observe(data, &a)
			}
		}
		if _, err = w.Write(rawLine); err != nil {
			a.Status = "client_write_error"
			return
		}
		if len(line) == 0 {
			if err = http.NewResponseController(w).Flush(); err != nil {
				a.Status = "client_write_error"
				return
			}
			if done {
				a.Status = "succeeded"
				return
			}
		}
	}
	mu.Lock()
	idle := expired
	mu.Unlock()
	if idle {
		a.Status = "upstream_idle_timeout"
	} else {
		a.Status = "broken_stream"
	}
	return
}
func observe(data []byte, a *call.Attempt) {
	var payload struct {
		Usage *call.Usage `json:"usage"`
	}
	if json.Unmarshal(data, &payload) == nil && payload.Usage != nil {
		a.Usage = payload.Usage
	}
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

type firstByteReader struct {
	io.Reader
	attempt *call.Attempt
}

func (r *firstByteReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if n > 0 && r.attempt.FirstByteAt == nil {
		now := time.Now()
		r.attempt.FirstByteAt = &now
	}
	return n, err
}
