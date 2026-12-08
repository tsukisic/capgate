package chat

import (
	"bytes"
	"errors"
	"fmt"
	"io"

	"github.com/tsukisic/capgate/internal/protocol/ir"
	"github.com/tsukisic/capgate/internal/protocol/sse"
)

// EventReader decodes one Chat SSE response; completion requires a full DONE frame.
type EventReader struct{}

func (EventReader) Read(lines *sse.LineReader, consume func(ir.Event) error) error {
	frames := sse.NewReaderFromLines(lines)
	var decoder Decoder
	for {
		frame, err := frames.Next()
		if errors.Is(err, io.EOF) {
			return fmt.Errorf("chat stream: missing DONE: %w", io.ErrUnexpectedEOF)
		}
		if err != nil {
			return err
		}
		if bytes.Equal(frame.Data, []byte("[DONE]")) {
			return nil
		}
		var deliveryErr error
		var upstreamErr error
		err = decoder.DecodeChunk(frame.Data, func(ev ir.Event) {
			if ev.Kind == ir.EventError {
				// Deliver the error event so the proxy can record the upstream message.
				_ = consume(ev)
				upstreamErr = fmt.Errorf("chat stream: %s", ev.Text)
				return
			}
			if deliveryErr == nil && upstreamErr == nil {
				deliveryErr = consume(ev)
			}
		})
		if err != nil {
			return err
		}
		if upstreamErr != nil {
			return upstreamErr
		}
		if deliveryErr != nil {
			return deliveryErr
		}
	}
}
