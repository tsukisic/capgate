package proxy

import (
	"bytes"
	"errors"
	"maps"
	"net/http"
	"time"

	"github.com/tsukisic/capgate/internal/protocol/ir"
)

type deliveryPhase uint8

const (
	deliveryPending deliveryPhase = iota
	deliveryCommitted
)

const (
	defaultMaxPendingBytes = 4 << 20
	defaultWriteTimeout    = 30 * time.Second
)

var errPendingBufferLimitExceeded = errors.New("pending response buffer limit exceeded")

// bufferedResponse keeps headers and bytes private while pending. Once committed,
// it forwards writes and flushes directly; a failed candidate can only be discarded
// during the pending phase.
type bufferedResponse struct {
	target          http.ResponseWriter
	header          http.Header
	status          int
	body            bytes.Buffer
	phase           deliveryPhase
	maxPendingBytes int
	writeTimeout    time.Duration
}

func newBufferedResponse(w http.ResponseWriter) *bufferedResponse {
	return &bufferedResponse{
		target:          w,
		header:          make(http.Header),
		maxPendingBytes: defaultMaxPendingBytes,
		writeTimeout:    defaultWriteTimeout,
	}
}

func (p *Proxy) newDelivery(w http.ResponseWriter) *bufferedResponse {
	buffered := newBufferedResponse(w)
	if p.maxPendingBytes > 0 {
		buffered.maxPendingBytes = p.maxPendingBytes
	}
	if p.writeTimeout > 0 {
		buffered.writeTimeout = p.writeTimeout
	}
	return buffered
}

func (w *bufferedResponse) Header() http.Header { return w.header }

func (w *bufferedResponse) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
}

func (w *bufferedResponse) Write(data []byte) (int, error) {
	if w.phase == deliveryPending {
		limit := w.maxPendingBytes
		if limit <= 0 {
			limit = defaultMaxPendingBytes
		}
		if w.body.Len()+len(data) > limit {
			return 0, errPendingBufferLimitExceeded
		}
		return w.body.Write(data)
	}
	if err := w.setWriteDeadline(); err != nil {
		return 0, err
	}
	defer w.clearWriteDeadline()
	return w.target.Write(data)
}

// flushWriter flushes the deepest response writer while honoring its FlushError
// method. Gin's ResponseWriter exposes an error-less Flusher that would otherwise
// hide write-deadline failures from http.ResponseController.
func flushWriter(w http.ResponseWriter) error {
	cur := w
	for cur != nil {
		if w, ok := cur.(interface{ WriteHeaderNow() }); ok {
			w.WriteHeaderNow()
		}
		if _, ok := cur.(interface{ FlushError() error }); ok {
			return http.NewResponseController(cur).Flush()
		}
		unwrapper, ok := cur.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			break
		}
		cur = unwrapper.Unwrap()
	}
	return http.NewResponseController(w).Flush()
}

func (w *bufferedResponse) FlushError() error {
	if w.phase == deliveryPending {
		return nil
	}
	if err := w.setWriteDeadline(); err != nil {
		return err
	}
	defer w.clearWriteDeadline()
	return flushWriter(w.target)
}

func (w *bufferedResponse) setWriteDeadline() error {
	if w.writeTimeout <= 0 {
		return nil
	}
	err := http.NewResponseController(w.target).SetWriteDeadline(time.Now().Add(w.writeTimeout))
	if err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	return nil
}

func (w *bufferedResponse) clearWriteDeadline() {
	if w.writeTimeout <= 0 {
		return
	}
	_ = http.NewResponseController(w.target).SetWriteDeadline(time.Time{})
}

func (w *bufferedResponse) commit() error {
	if w.phase == deliveryCommitted {
		return nil
	}
	maps.Copy(w.target.Header(), w.header)
	status := w.status
	if status == 0 {
		status = http.StatusOK
	}
	w.phase = deliveryCommitted
	if err := w.setWriteDeadline(); err != nil {
		return err
	}
	defer w.clearWriteDeadline()
	w.target.WriteHeader(status)
	if _, err := w.body.WriteTo(w.target); err != nil {
		return err
	}
	// Flushes made while pending were no-ops, so the first committed content is flushed here.
	if err := flushWriter(w.target); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	return nil
}

func commitResponse(w http.ResponseWriter) error {
	if buffered, ok := w.(*bufferedResponse); ok {
		return buffered.commit()
	}
	return nil
}

func isCommitted(w http.ResponseWriter) bool {
	if buffered, ok := w.(*bufferedResponse); ok {
		return buffered.phase == deliveryCommitted
	}
	return true
}

// candidateOutput commits streaming output when Consume receives effective content.
type candidateOutput struct {
	clientOutput
	delivery *bufferedResponse
	stream   bool
}

func (o candidateOutput) Consume(ev ir.Event) error {
	if err := o.clientOutput.Consume(ev); err != nil {
		return err
	}
	if o.stream && ev.StartsOutput() {
		return o.delivery.commit()
	}
	return nil
}
