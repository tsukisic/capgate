package responses

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/tsukisic/capgate/internal/protocol/ir"
	"github.com/tsukisic/capgate/internal/protocol/sse"
)

type decodedItem struct {
	Type      string        `json:"type"`
	CallID    string        `json:"call_id"`
	Name      string        `json:"name"`
	Input     string        `json:"input"`
	Arguments string        `json:"arguments"`
	Content   []outputText  `json:"content"`
	Summary   []summaryText `json:"summary"`
}

type decodedResponse struct {
	Status     responseStatus     `json:"status"`
	Output     []decodedItem      `json:"output"`
	Usage      *responseUsage     `json:"usage"`
	Incomplete *incompleteDetails `json:"incomplete_details"`
	Error      *errorDetail       `json:"error"`
}

type decodedEvent struct {
	Type     string          `json:"type"`
	Index    int             `json:"output_index"`
	Input    string          `json:"input"`
	Delta    string          `json:"delta"`
	Item     decodedItem     `json:"item"`
	Response decodedResponse `json:"response"`
	Error    *errorDetail    `json:"error"`
	Code     string          `json:"code"`
	Message  string          `json:"message"`
}

type Decoder struct {
	done bool
	// Map Responses output positions to tool-only indices in start order.
	toolIndexes map[int]int
}

func (d *Decoder) startTool(outputIndex int) (int, error) {
	if d.toolIndexes == nil {
		d.toolIndexes = make(map[int]int)
	}
	if _, exists := d.toolIndexes[outputIndex]; exists {
		return 0, fmt.Errorf("duplicate tool at output_index %d", outputIndex)
	}
	index := len(d.toolIndexes)
	d.toolIndexes[outputIndex] = index
	return index, nil
}

func (d *Decoder) emitArguments(outputIndex int, args string, emit func(ir.Event)) error {
	index, ok := d.toolIndexes[outputIndex]
	if !ok {
		return fmt.Errorf("tool arguments before call at output_index %d", outputIndex)
	}
	emit(ir.Event{Kind: ir.EventToolArgsDelta, Index: index, Text: args})
	return nil
}

func (d *Decoder) finish(r decodedResponse, emit func(ir.Event)) {
	if u := r.Usage; u != nil && u.Input != nil && u.Output != nil {
		tokens := ir.Usage{InputTokens: *u.Input, OutputTokens: *u.Output, TotalTokens: u.Total}
		if u.InputDetails != nil {
			tokens.CachedTokens = u.InputDetails.CachedTokens
		}
		if u.OutputDetails != nil {
			tokens.ReasoningTokens = u.OutputDetails.ReasoningTokens
		}
		emit(ir.Event{Kind: ir.EventUsage, Usage: tokens})
	}
	stop := ir.StopReasonStop
	if len(d.toolIndexes) > 0 {
		stop = ir.StopReasonToolCalls
	}
	if r.Incomplete != nil {
		switch r.Incomplete.Reason {
		case "max_output_tokens":
			stop = ir.StopReasonLength
		case "content_filter":
			stop = ir.StopReasonContentFilter
		}
	}
	emit(ir.Event{Kind: ir.EventStop, Stop: stop})
	d.done = true
}

func (d *Decoder) DecodeChunk(data []byte, emit func(ir.Event)) error {
	var e decodedEvent
	if err := json.Unmarshal(data, &e); err != nil {
		return fmt.Errorf("responses event: %w", err)
	}
	switch e.Type {
	case eventResponseCreated:
		emit(ir.Event{Kind: ir.EventStart})
	case eventOutputItemAdded:
		if e.Item.Type == string(itemFunction) || e.Item.Type == string(itemCustom) {
			index, err := d.startTool(e.Index)
			if err != nil {
				return err
			}
			emit(ir.Event{Kind: ir.EventToolCallStart, Index: index, CallID: e.Item.CallID, Name: e.Item.Name})
		}
	case eventOutputTextDelta:
		if e.Delta != "" {
			emit(ir.Event{Kind: ir.EventTextDelta, Text: e.Delta})
		}
	case eventReasoningSummaryDelta, eventReasoningTextDelta:
		if e.Delta != "" {
			emit(ir.Event{Kind: ir.EventReasoningDelta, Text: e.Delta})
		}
	case eventCustomToolInputDone:
		return d.emitArguments(e.Index, string(encodeCustomInput(e.Input)), emit)
	case eventFunctionArgsDelta:
		if e.Delta != "" {
			return d.emitArguments(e.Index, e.Delta, emit)
		}
	case eventResponseCompleted, eventResponseIncomplete:
		d.finish(e.Response, emit)
	case eventResponseFailed, "error":
		message := e.Message
		errCode := e.Code
		var errType string
		if e.Error != nil {
			if e.Error.Message != "" {
				message = e.Error.Message
			}
			if e.Error.Code != "" {
				errCode = e.Error.Code
			}
			if e.Error.Type != "" {
				errType = e.Error.Type
			}
		}
		if e.Response.Error != nil {
			if e.Response.Error.Message != "" {
				message = e.Response.Error.Message
			}
			if e.Response.Error.Code != "" {
				errCode = e.Response.Error.Code
			}
			if e.Response.Error.Type != "" {
				errType = e.Response.Error.Type
			}
		}
		emit(ir.Event{Kind: ir.EventError, Text: message, ErrorType: errType, ErrorCode: errCode})
	}
	return nil
}

func (d *Decoder) DecodeResponse(data []byte, emit func(ir.Event)) error {
	var r decodedResponse
	if err := json.Unmarshal(data, &r); err != nil {
		return fmt.Errorf("responses response: %w", err)
	}
	if r.Error != nil {
		emit(ir.Event{Kind: ir.EventError, Text: r.Error.Message, ErrorType: r.Error.Type, ErrorCode: r.Error.Code})
		return nil
	}
	for i, item := range r.Output {
		switch item.Type {
		case "message":
			for _, p := range item.Content {
				if p.Text != "" {
					emit(ir.Event{Kind: ir.EventTextDelta, Text: p.Text})
				}
			}
		case "reasoning":
			for _, p := range item.Summary {
				if p.Text != "" {
					emit(ir.Event{Kind: ir.EventReasoningDelta, Text: p.Text})
				}
			}
		case string(itemFunction), string(itemCustom):
			if item.Type == string(itemCustom) {
				item.Arguments = string(encodeCustomInput(item.Input))
			}
			index, err := d.startTool(i)
			if err != nil {
				return err
			}
			emit(ir.Event{Kind: ir.EventToolCallStart, Index: index, CallID: item.CallID, Name: item.Name})
			emit(ir.Event{Kind: ir.EventToolArgsDelta, Index: index, Text: item.Arguments})
		}
	}
	d.finish(r, emit)
	return nil
}

type EventReader struct{}

func (EventReader) Read(lines *sse.LineReader, consume func(ir.Event) error) error {
	frames := sse.NewReaderFromLines(lines)
	var d Decoder
	for {
		f, err := frames.Next()
		if errors.Is(err, io.EOF) {
			return fmt.Errorf("responses stream: missing terminal response: %w", io.ErrUnexpectedEOF)
		}
		if err != nil {
			return err
		}
		var deliveryErr error
		err = d.DecodeChunk(f.Data, func(e ir.Event) {
			if deliveryErr != nil {
				return
			}
			if e.Kind == ir.EventError {
				// Deliver the error event so the proxy can record the upstream message.
				_ = consume(e)
				deliveryErr = fmt.Errorf("responses stream: %s", e.Text)
				return
			}
			deliveryErr = consume(e)
		})
		if err != nil {
			return err
		}
		if deliveryErr != nil {
			return deliveryErr
		}
		if d.done {
			return nil
		}
	}
}
