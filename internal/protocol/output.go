package protocol

import (
	"net/http"

	"github.com/tsukisic/capgate/internal/protocol/ir"
)

// EventEncoder streams IR events to an underlying writer.
type EventEncoder interface {
	Encode(ir.Event) error
	Close() error
}

// StreamOutput owns shared client output framing for both streaming SSE encoders
// and non-streaming IR result collection.
type StreamOutput struct {
	writer       http.ResponseWriter
	stream       bool
	encoder      EventEncoder
	encodeResult func(ir.Result) ([]byte, error)
	collector    ir.Collector
	committed    bool
}

func NewStreamOutput(w http.ResponseWriter, stream bool, encoder EventEncoder, encodeResult func(ir.Result) ([]byte, error)) StreamOutput {
	return StreamOutput{
		writer:       w,
		stream:       stream,
		encoder:      encoder,
		encodeResult: encodeResult,
	}
}

func (o *StreamOutput) Consume(ev ir.Event) error {
	if !o.stream {
		o.collector.Add(ev)
		return nil
	}
	if !o.committed {
		o.writer.Header().Set("Content-Type", "text/event-stream")
		o.committed = true
	}
	if err := o.encoder.Encode(ev); err != nil {
		return err
	}
	return http.NewResponseController(o.writer).Flush()
}

func (o *StreamOutput) Close() error {
	if o.stream {
		if err := o.encoder.Close(); err != nil {
			return err
		}
		return http.NewResponseController(o.writer).Flush()
	}
	result, err := o.collector.Result()
	if err != nil {
		return err
	}
	data, err := o.encodeResult(result)
	if err != nil {
		return err
	}
	o.writer.Header().Set("Content-Type", "application/json")
	o.committed = true
	_, err = o.writer.Write(data)
	return err
}
