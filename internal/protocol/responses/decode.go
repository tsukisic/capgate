package responses

import (
	"encoding/json"
	"fmt"
	"io"

	"github.com/tsukisic/gateway/internal/protocol/ir"
	"github.com/tsukisic/gateway/internal/protocol/sse"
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
	Message  string          `json:"message"`
}

type Decoder struct {
	done  bool
	tools bool
}

func (d *Decoder) finish(r decodedResponse, emit func(ir.Event)) {
	if r.Usage != nil {
		emit(ir.Event{Kind: ir.EventUsage, Usage: ir.Usage{InputTokens: r.Usage.Input, OutputTokens: r.Usage.Output, TotalTokens: r.Usage.Total}})
	}
	stop := ir.StopReasonStop
	if d.tools {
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
	case "response.created":
		emit(ir.Event{Kind: ir.EventStart})
	case "response.output_item.added":
		if e.Item.Type == "function_call" || e.Item.Type == "custom_tool_call" {
			d.tools = true
			emit(ir.Event{Kind: ir.EventToolCallStart, Index: e.Index, CallID: e.Item.CallID, Name: e.Item.Name})
		}
	case "response.output_text.delta":
		emit(ir.Event{Kind: ir.EventTextDelta, Text: e.Delta})
	case "response.reasoning_summary_text.delta", "response.reasoning_text.delta":
		emit(ir.Event{Kind: ir.EventReasoningDelta, Text: e.Delta})
	case "response.custom_tool_call_input.done":
		args, _ := json.Marshal(customArguments{Input: e.Input})
		emit(ir.Event{Kind: ir.EventToolArgsDelta, Index: e.Index, Text: string(args)})
	case "response.function_call_arguments.delta":
		emit(ir.Event{Kind: ir.EventToolArgsDelta, Index: e.Index, Text: e.Delta})
	case "response.completed", "response.incomplete":
		d.finish(e.Response, emit)
	case "response.failed", "error":
		message := e.Message
		if e.Response.Error != nil {
			message = e.Response.Error.Message
		}
		emit(ir.Event{Kind: ir.EventError, Text: message})
	}
	return nil
}

func (d *Decoder) DecodeResponse(data []byte, emit func(ir.Event)) error {
	var r decodedResponse
	if err := json.Unmarshal(data, &r); err != nil {
		return fmt.Errorf("responses response: %w", err)
	}
	if r.Error != nil {
		emit(ir.Event{Kind: ir.EventError, Text: r.Error.Message})
		return nil
	}
	for i, item := range r.Output {
		switch item.Type {
		case "message":
			for _, p := range item.Content {
				emit(ir.Event{Kind: ir.EventTextDelta, Text: p.Text})
			}
		case "reasoning":
			for _, p := range item.Summary {
				emit(ir.Event{Kind: ir.EventReasoningDelta, Text: p.Text})
			}
		case "function_call", "custom_tool_call":
			if item.Type == "custom_tool_call" {
				args, _ := json.Marshal(customArguments{Input: item.Input})
				item.Arguments = string(args)
			}
			d.tools = true
			emit(ir.Event{Kind: ir.EventToolCallStart, Index: i, CallID: item.CallID, Name: item.Name})
			emit(ir.Event{Kind: ir.EventToolArgsDelta, Index: i, Text: item.Arguments})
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
		if err == io.EOF {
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
