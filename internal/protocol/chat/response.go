package chat

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"

	"github.com/tsukisic/capgate/internal/protocol/ir"
	"github.com/tsukisic/capgate/internal/protocol/sse"
)

type usage struct {
	Prompt            *int64             `json:"prompt_tokens"`
	Completion        *int64             `json:"completion_tokens"`
	Total             int64              `json:"total_tokens"`
	PromptDetails     *promptDetails     `json:"prompt_tokens_details,omitempty"`
	CompletionDetails *completionDetails `json:"completion_tokens_details,omitempty"`
}

type promptDetails struct {
	CachedTokens *int64 `json:"cached_tokens"`
}

type completionDetails struct {
	ReasoningTokens *int64 `json:"reasoning_tokens"`
}

func encodeUsage(u ir.Usage) *usage {
	w := &usage{Prompt: &u.InputTokens, Completion: &u.OutputTokens, Total: u.TotalTokens}
	if u.CachedTokens != nil {
		w.PromptDetails = &promptDetails{CachedTokens: u.CachedTokens}
	}
	if u.ReasoningTokens != nil {
		w.CompletionDetails = &completionDetails{ReasoningTokens: u.ReasoningTokens}
	}
	return w
}

type choice struct {
	Index   int            `json:"index"`
	Delta   *message       `json:"delta,omitempty"`
	Message *message       `json:"message,omitempty"`
	Finish  *ir.StopReason `json:"finish_reason"`
}

type response struct {
	ID      string          `json:"id"`
	Object  string          `json:"object"`
	Model   string          `json:"model"`
	Created int64           `json:"created"`
	Choices []choice        `json:"choices"`
	Usage   *usage          `json:"usage,omitempty"`
	Error   json.RawMessage `json:"error,omitempty"`
}

// Decoder consumes complete SSE data payloads. Proxy observers can use the same
// decoder without owning the upstream reader or changing forwarding behavior.
type Decoder struct {
	started bool
	tools   map[int]bool
}

func (d *Decoder) DecodeChunk(data []byte, emit func(ir.Event)) error {
	var wire response
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	return d.decode(wire, emit)
}

func (d *Decoder) DecodeResponse(data []byte, emit func(ir.Event)) error {
	var wire response
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	for i := range wire.Choices {
		choice := &wire.Choices[i]
		choice.Delta = choice.Message
		if choice.Delta == nil {
			continue
		}
		for index := range choice.Delta.ToolCalls {
			choice.Delta.ToolCalls[index].Index = &index
		}
	}
	return d.decode(wire, emit)
}

func (d *Decoder) decode(w response, emit func(ir.Event)) error {
	if len(w.Error) > 0 && string(w.Error) != "null" {
		emit(decodeWireError(w.Error))
		return fmt.Errorf("upstream error: %s", w.Error)
	}
	if !d.started {
		d.started = true
		emit(ir.Event{Kind: ir.EventStart})
	}
	for _, c := range w.Choices {
		if c.Index != 0 {
			continue
		}
		m := c.Delta
		if m == nil {
			m = &message{}
		}
		if reasoning := m.effectiveReasoning(); reasoning != "" {
			emit(ir.Event{Kind: ir.EventReasoningDelta, Text: reasoning})
		}
		if len(m.Content) > 0 && string(m.Content) != "null" {
			var text string
			if err := json.Unmarshal(m.Content, &text); err != nil {
				return fmt.Errorf("response content: %w", err)
			}
			if text != "" {
				emit(ir.Event{Kind: ir.EventTextDelta, Text: text})
			}
		}
		for _, t := range m.ToolCalls {
			if t.Index == nil || *t.Index < 0 {
				return fmt.Errorf("missing or invalid tool index")
			}
			index := *t.Index
			if d.tools == nil {
				d.tools = make(map[int]bool)
			}
			if !d.tools[index] {
				if t.ID == "" || t.Function.Name == "" {
					return fmt.Errorf("tool arguments before call identity at index %d", index)
				}
				d.tools[index] = true
				emit(ir.Event{Kind: ir.EventToolCallStart, Index: index, CallID: t.ID, Name: t.Function.Name})
			}
			if t.Function.Arguments != "" {
				emit(ir.Event{Kind: ir.EventToolArgsDelta, Index: index, Text: t.Function.Arguments})
			}
		}
		if c.Finish != nil {
			emit(ir.Event{Kind: ir.EventStop, Stop: *c.Finish})
		}
	}
	if u := w.Usage; u != nil && u.Prompt != nil && u.Completion != nil {
		tokens := ir.Usage{InputTokens: *u.Prompt, OutputTokens: *u.Completion, TotalTokens: u.Total}
		if u.PromptDetails != nil {
			tokens.CachedTokens = u.PromptDetails.CachedTokens
		}
		if u.CompletionDetails != nil {
			tokens.ReasoningTokens = u.CompletionDetails.ReasoningTokens
		}
		emit(ir.Event{Kind: ir.EventUsage, Usage: tokens})
	}
	return nil
}

// Decode reads SSE until a complete DONE frame. emit runs synchronously.
func Decode(r io.Reader, emit func(ir.Event)) error {
	reader := sse.NewReader(r)
	defer reader.Release()
	var decoder Decoder
	for {
		frame, err := reader.Next()
		if errors.Is(err, io.EOF) {
			return io.ErrUnexpectedEOF
		}
		if err != nil {
			return err
		}
		if len(frame.Data) == 0 {
			continue
		}
		if bytes.Equal(frame.Data, []byte("[DONE]")) {
			return nil
		}
		if err = decoder.DecodeChunk(frame.Data, emit); err != nil {
			return err
		}
	}
}

// Encoder owns the caller-provided response identity. Stop emits finish_reason;
// Close writes DONE after any trailing usage events have been encoded.
type Encoder struct {
	writer    io.Writer
	id, model string
	created   int64
}

func NewEncoder(w io.Writer, id, model string, created int64) *Encoder {
	return &Encoder{writer: w, id: id, model: model, created: created}
}

func (e *Encoder) Encode(event ir.Event) error {
	w := response{ID: e.id, Model: e.model, Created: e.created, Object: "chat.completion.chunk", Choices: []choice{}}
	c := choice{Index: 0, Delta: &message{}}
	switch event.Kind {
	case ir.EventStart:
		c.Delta.Role = "assistant"
	case ir.EventTextDelta:
		c.Delta.Content, _ = json.Marshal(event.Text)
	case ir.EventReasoningDelta:
		c.Delta.Reasoning = event.Text
	case ir.EventToolCallStart:
		c.Delta.ToolCalls = []toolCall{{Index: &event.Index, ID: event.CallID, Type: "function", Function: functionCall{Name: event.Name}}}
	case ir.EventToolArgsDelta:
		c.Delta.ToolCalls = []toolCall{{Index: &event.Index, Function: functionCall{Arguments: event.Text}}}
	case ir.EventStop:
		c.Finish = &event.Stop
	case ir.EventUsage:
		w.Usage = encodeUsage(event.Usage)
	case ir.EventError:
		return fmt.Errorf("upstream: %s", event.Text)
	default:
		return fmt.Errorf("unknown event kind %d", event.Kind)
	}
	if event.Kind != ir.EventUsage {
		w.Choices = append(w.Choices, c)
	}
	body, err := json.Marshal(w)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(e.writer, "data: %s\n\n", body)
	return err
}

func (e *Encoder) Close() error {
	_, err := io.WriteString(e.writer, "data: [DONE]\n\n")
	return err
}

func EncodeResult(result ir.Result, id, model string, created int64) ([]byte, error) {
	m := message{Role: "assistant"}
	var text bytes.Buffer
	for _, p := range result.Parts {
		switch p.Kind {
		case ir.PartText:
			text.WriteString(p.Text)
		case ir.PartReasoning:
			m.Reasoning += p.Text
		case ir.PartToolCall:
			m.ToolCalls = append(m.ToolCalls, toolCall{ID: p.CallID, Type: "function", Function: functionCall{Name: p.Name, Arguments: string(p.Args)}})
		default:
			return nil, fmt.Errorf("unsupported response part %q", p.Kind)
		}
	}
	m.Content, _ = json.Marshal(text.String())
	w := response{ID: id, Model: model, Created: created, Object: "chat.completion", Choices: []choice{{Index: 0, Message: &m, Finish: &result.Stop}}}
	if result.Usage != nil {
		w.Usage = encodeUsage(*result.Usage)
	}
	return json.Marshal(w)
}

func decodeWireError(raw json.RawMessage) ir.Event {
	var detail struct {
		Message string `json:"message"`
		Type    string `json:"type"`
		Code    any    `json:"code"`
	}
	if err := json.Unmarshal(raw, &detail); err == nil {
		text := detail.Message
		if text == "" {
			text = string(raw)
		}
		return ir.Event{
			Kind:      ir.EventError,
			Text:      text,
			ErrorType: detail.Type,
			ErrorCode: stringifyErrorCode(detail.Code),
		}
	}
	return ir.Event{Kind: ir.EventError, Text: string(raw)}
}

func stringifyErrorCode(v any) string {
	switch c := v.(type) {
	case string:
		return c
	case float64:
		return strconv.FormatInt(int64(c), 10)
	default:
		return ""
	}
}
