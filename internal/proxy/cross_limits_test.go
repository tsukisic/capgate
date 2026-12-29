package proxy

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/route"
)

func responsesDeltaFrame(text string) string {
	return "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"sequence_number\":1,\"output_index\":0,\"content_index\":0,\"item_id\":\"i1\",\"delta\":\"" + text + "\"}\n\n"
}

func TestCrossNonStreamResponseBodyLimitAndPendingSeparation(t *testing.T) {
	t.Parallel()

	t.Run("upstream_delta_stream_exceeds_body_limit_fails_over", func(t *testing.T) {
		t.Parallel()
		bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			frame := responsesDeltaFrame("stale")
			for {
				if _, err := io.WriteString(w, frame); err != nil {
					return
				}
				select {
				case <-r.Context().Done():
					return
				default:
				}
			}
		}))
		defer bad.Close()
		good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, sseCompleteStream(protocol.ProtocolResponses))
		}))
		defer good.Close()

		badCandidate := makeHardeningCandidate("bad", bad.URL, protocol.ProtocolResponses)
		goodCandidate := makeHardeningCandidate("good", good.URL, protocol.ProtocolResponses)
		p := newHardeningProxy(badCandidate, goodCandidate)
		p.maxResponseBodyBytes = 8 << 10
		rec := httptest.NewRecorder()
		request := fallbackRequest(t, protocol.ProtocolChat, false)
		out := p.DispatchCandidates(rec, httptest.NewRequest(http.MethodPost, "/", nil),
			call.Call{Protocol: protocol.ProtocolChat, StartedAt: time.Now()},
			[]route.Candidate{badCandidate, goodCandidate}, request)
		if out.Status != call.StatusSucceeded || len(out.Attempts) != 2 ||
			out.Attempts[0].Status != call.StatusUpstreamError || out.Attempts[0].FirstOutputAt != nil {
			t.Fatalf("cross non-stream body limit failover outcome = %+v", out)
		}
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "hello") {
			t.Fatalf("cross non-stream body limit failover response: code=%d body=%q", rec.Code, rec.Body.String())
		}
	})

	t.Run("valid_body_larger_than_stream_pending_limit_succeeds", func(t *testing.T) {
		t.Parallel()
		content := strings.Repeat("z", 4<<10)
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, responsesDeltaFrame(content))
			_, _ = io.WriteString(w, "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"r1\",\"status\":\"completed\",\"output\":[]}}\n\n")
		}))
		defer upstream.Close()

		candidate := makeHardeningCandidate("up", upstream.URL, protocol.ProtocolResponses)
		p := newHardeningProxy(candidate)
		p.maxPendingBytes = 1 << 10
		p.maxResponseBodyBytes = 64 << 10
		rec := httptest.NewRecorder()
		request := fallbackRequest(t, protocol.ProtocolChat, false)
		out := p.DispatchCandidates(rec, httptest.NewRequest(http.MethodPost, "/", nil),
			call.Call{Protocol: protocol.ProtocolChat, StartedAt: time.Now()},
			[]route.Candidate{candidate}, request)
		if out.Status != call.StatusSucceeded || len(out.Attempts) != 1 {
			t.Fatalf("valid cross non-stream outcome = %+v", out)
		}
		if rec.Code != http.StatusOK || len(rec.Body.Bytes()) <= p.maxPendingBytes ||
			!strings.Contains(rec.Body.String(), content) {
			t.Fatalf("valid cross non-stream response: code=%d bodyLen=%d", rec.Code, rec.Body.Len())
		}
	})
}

func TestCrossStreamFirstOutputPendingOverflowFailsOver(t *testing.T) {
	t.Parallel()
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, responsesDeltaFrame(strings.Repeat("x", 2048)))
	}))
	defer bad.Close()
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseCompleteStream(protocol.ProtocolResponses))
	}))
	defer good.Close()

	badCandidate := makeHardeningCandidate("bad", bad.URL, protocol.ProtocolResponses)
	goodCandidate := makeHardeningCandidate("good", good.URL, protocol.ProtocolResponses)
	p := newHardeningProxy(badCandidate, goodCandidate)
	p.maxPendingBytes = 512
	rec := httptest.NewRecorder()
	request := fallbackRequest(t, protocol.ProtocolChat, true)
	out := p.DispatchCandidates(rec, httptest.NewRequest(http.MethodPost, "/", nil),
		call.Call{Protocol: protocol.ProtocolChat, Stream: true, StartedAt: time.Now()},
		[]route.Candidate{badCandidate, goodCandidate}, request)
	if out.Status != call.StatusSucceeded || len(out.Attempts) != 2 ||
		out.Attempts[0].Status != call.StatusUpstreamError || out.Attempts[0].FirstOutputAt != nil {
		t.Fatalf("first output pending overflow failover outcome = %+v", out)
	}
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "hello") ||
		strings.Contains(rec.Body.String(), "xxxx") {
		t.Fatalf("first output pending overflow response: code=%d body=%q", rec.Code, rec.Body.String())
	}
}

type slowWriteConn struct {
	net.Conn
	mu       sync.Mutex
	deadline time.Time
}

func (c *slowWriteConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	c.deadline = t
	c.mu.Unlock()
	return c.Conn.SetWriteDeadline(t)
}

func (c *slowWriteConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	deadline := c.deadline
	c.mu.Unlock()
	if !deadline.IsZero() {
		if wait := time.Until(deadline); wait > 0 {
			time.Sleep(wait)
		}
	}
	return c.Conn.Write(p)
}

type slowListener struct {
	net.Listener
}

func (l slowListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &slowWriteConn{Conn: conn}, nil
}

func TestGinFlushTimeoutReturnsClientWriteError(t *testing.T) {
	gin.SetMode(gin.TestMode)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseCompleteStream(protocol.ProtocolChat))
	}))
	defer upstream.Close()

	candidate := makeHardeningCandidate("up", upstream.URL, protocol.ProtocolChat)
	p := newHardeningProxy(candidate)
	p.writeTimeout = 120 * time.Millisecond
	p.idleTimeout = 5 * time.Second
	request := fallbackRequest(t, protocol.ProtocolChat, true)
	results := make(chan call.Outcome, 1)

	router := gin.New()
	router.POST("/v1/chat/completions", func(c *gin.Context) {
		results <- p.DispatchCandidates(c.Writer, c.Request,
			call.Call{Protocol: protocol.ProtocolChat, Stream: true, StartedAt: time.Now()},
			[]route.Candidate{candidate}, request)
	})
	srv := httptest.NewUnstartedServer(router)
	srv.Listener = slowListener{Listener: srv.Listener}
	srv.Start()
	defer srv.Close()

	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	requestText := "POST /v1/chat/completions HTTP/1.1\r\nHost: " + srv.Listener.Addr().String() +
		"\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{}"
	if _, err := io.WriteString(conn, requestText); err != nil {
		t.Fatal(err)
	}
	// Deliberately never read from conn: only the flush write deadline can fail.
	select {
	case out := <-results:
		if out.Status != call.StatusClientWriteError || len(out.Attempts) != 1 ||
			out.Attempts[0].Status != call.StatusClientWriteError {
			t.Fatalf("gin flush timeout outcome = %+v", out)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not return after gin flush timeout")
	}
}
