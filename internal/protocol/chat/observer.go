package chat

import (
	"bytes"

	"github.com/tsukisic/gateway/internal/protocol/ir"
	"github.com/tsukisic/gateway/internal/protocol/sse"
)

type Observer struct {
	decoder Decoder
	done    bool
	failed  bool
}

func (o *Observer) emit(consume func(ir.Event)) func(ir.Event) {
	return func(e ir.Event) {
		if e.Kind == ir.EventError {
			o.failed = true
		}
		consume(e)
	}
}

func (o *Observer) Observe(frame sse.Frame, consume func(ir.Event)) error {
	if bytes.Equal(frame.Data, []byte("[DONE]")) {
		o.done = true
		return nil
	}
	return o.decoder.DecodeChunk(frame.Data, o.emit(consume))
}

func (o *Observer) DecodeResponse(data []byte, consume func(ir.Event)) error {
	return o.decoder.DecodeResponse(data, o.emit(consume))
}

func (o *Observer) Completed() bool { return o.done }

func (o *Observer) Failed() bool { return o.failed }
