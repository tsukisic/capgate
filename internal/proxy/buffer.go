package proxy

import (
	"bytes"
	"errors"
	"net/http"

	"github.com/tsukisic/gateway/internal/protocol"
	"github.com/tsukisic/gateway/internal/protocol/ir"
	"github.com/tsukisic/gateway/internal/protocol/sse"
)

type deliveryPhase uint8

const (
	deliveryPending deliveryPhase = iota
	deliveryCommitted
)

// bufferedResponse keeps headers and bytes private while pending. Once committed,
// it forwards writes and flushes directly; a failed candidate can only be discarded
// during the pending phase.
type bufferedResponse struct {
	target       http.ResponseWriter
	header       http.Header
	status       int
	body         bytes.Buffer
	failure      protocol.StreamFailureWriter
	failureCode  protocol.StreamErrorCode
	observeFrame func(sse.Frame)
	message      string
	phase        deliveryPhase
}

func newBufferedResponse(w http.ResponseWriter) *bufferedResponse {
	return &bufferedResponse{target: w, header: make(http.Header)}
}

func (w *bufferedResponse) Header() http.Header { return w.header }

func (w *bufferedResponse) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
}

func (w *bufferedResponse) Write(data []byte) (int, error) {
	if w.phase == deliveryCommitted {
		return w.target.Write(data)
	}
	return w.body.Write(data)
}

func (w *bufferedResponse) FlushError() error {
	if w.phase == deliveryCommitted {
		return http.NewResponseController(w.target).Flush()
	}
	return nil
}

func (w *bufferedResponse) commit() error {
	if w.phase == deliveryCommitted {
		return nil
	}
	for key, values := range w.header {
		w.target.Header()[key] = values
	}
	status := w.status
	if status == 0 {
		status = http.StatusOK
	}
	w.phase = deliveryCommitted
	w.target.WriteHeader(status)
	if _, err := w.body.WriteTo(w.target); err != nil {
		return err
	}
	// Flushes made while pending were no-ops, so the first committed content is flushed here.
	if err := http.NewResponseController(w.target).Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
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

// candidateOutput commits streaming output when Consume receives effective content.
type candidateOutput struct {
	ClientOutput
	delivery *bufferedResponse
	stream   bool
}

func (o candidateOutput) Consume(ev ir.Event) error {
	if err := o.ClientOutput.Consume(ev); err != nil {
		return err
	}
	if o.stream && (ev.Kind == ir.EventTextDelta || ev.Kind == ir.EventReasoningDelta || ev.Kind == ir.EventToolCallStart) {
		return o.delivery.commit()
	}
	return nil
}
