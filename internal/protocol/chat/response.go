package chat

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/tsukisic/gateway/internal/protocol/ir"
)

const MaxSSELineBytes = 8 * 1024 * 1024

type usage struct {
	Prompt     int64 `json:"prompt_tokens"`
	Completion int64 `json:"completion_tokens"`
	Total      int64 `json:"total_tokens"`
}
type choice struct {
	Index   int      `json:"index"`
	Delta   *message `json:"delta,omitempty"`
	Message *message `json:"message,omitempty"`
	Finish  *string  `json:"finish_reason"`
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

func (d *Decoder) Decode(data []byte, stream bool, emit func(ir.Event)) error {
	var w response
	if err := json.Unmarshal(data, &w); err != nil {
		return err
	}
	if len(w.Error) > 0 && string(w.Error) != "null" {
		emit(ir.Event{Kind: ir.Error, Text: string(w.Error)})
		return fmt.Errorf("upstream error: %s", w.Error)
	}
	if !d.started {
		d.started = true
		emit(ir.Event{Kind: ir.Start})
	}
	for _, c := range w.Choices {
		if c.Index != 0 {
			continue
		}
		m := c.Delta
		if !stream {
			m = c.Message
		}
		if m == nil {
			m = &message{}
		}
		if m.Reasoning != "" {
			emit(ir.Event{Kind: ir.ReasoningDelta, Text: m.Reasoning})
		}
		if len(m.Content) > 0 && string(m.Content) != "null" {
			var text string
			if err := json.Unmarshal(m.Content, &text); err != nil {
				return fmt.Errorf("response content: %w", err)
			}
			if text != "" {
				emit(ir.Event{Kind: ir.TextDelta, Text: text})
			}
		}
		for i, t := range m.ToolCalls {
			index := i
			if stream {
				if t.Index == nil || *t.Index < 0 {
					return fmt.Errorf("missing or invalid tool index")
				}
				index = *t.Index
			}
			if d.tools == nil {
				d.tools = make(map[int]bool)
			}
			if !d.tools[index] {
				if t.ID == "" || t.Function.Name == "" {
					return fmt.Errorf("tool arguments before call identity at index %d", index)
				}
				d.tools[index] = true
				emit(ir.Event{Kind: ir.ToolCallStart, Index: index, CallID: t.ID, Name: t.Function.Name})
			}
			if t.Function.Arguments != "" {
				emit(ir.Event{Kind: ir.ToolArgsDelta, Index: index, Text: t.Function.Arguments})
			}
		}
		if c.Finish != nil {
			emit(ir.Event{Kind: ir.Stop, Stop: *c.Finish})
		}
	}
	if w.Usage != nil {
		emit(ir.Event{Kind: ir.UsageEvent, Usage: ir.Usage{InputTokens: w.Usage.Prompt, OutputTokens: w.Usage.Completion, TotalTokens: w.Usage.Total}})
	}
	return nil
}

// Decode reads SSE until a complete DONE frame. emit runs synchronously.
func Decode(r io.Reader, emit func(ir.Event)) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64*1024), MaxSSELineBytes+1)
	var decoder Decoder
	var data []string
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			payload := strings.Join(data, "\n")
			data = nil
			if payload == "[DONE]" {
				return nil
			}
			if payload != "" {
				if err := decoder.Decode([]byte(payload), true, emit); err != nil {
					return err
				}
			}
		} else if strings.HasPrefix(line, "data:") {
			data = append(data, strings.TrimPrefix(strings.TrimPrefix(line, "data:"), " "))
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	return io.ErrUnexpectedEOF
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
	case ir.Start:
		c.Delta.Role = "assistant"
	case ir.TextDelta:
		c.Delta.Content, _ = json.Marshal(event.Text)
	case ir.ReasoningDelta:
		c.Delta.Reasoning = event.Text
	case ir.ToolCallStart:
		c.Delta.ToolCalls = []toolCall{{Index: &event.Index, ID: event.CallID, Type: "function", Function: function{Name: event.Name}}}
	case ir.ToolArgsDelta:
		c.Delta.ToolCalls = []toolCall{{Index: &event.Index, Function: function{Arguments: event.Text}}}
	case ir.Stop:
		c.Finish = &event.Stop
	case ir.UsageEvent:
		w.Usage = &usage{event.Usage.InputTokens, event.Usage.OutputTokens, event.Usage.TotalTokens}
	case ir.Error:
		return fmt.Errorf("upstream: %s", event.Text)
	default:
		return fmt.Errorf("unknown event kind %d", event.Kind)
	}
	if event.Kind != ir.UsageEvent {
		w.Choices = append(w.Choices, c)
	}
	body, err := json.Marshal(w)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(e.writer, "data: %s\n\n", body)
	return err
}
func (e *Encoder) Close() error { _, err := io.WriteString(e.writer, "data: [DONE]\n\n"); return err }
func EncodeResult(result ir.Result, id, model string, created int64) ([]byte, error) {
	m := message{Role: "assistant"}
	var text bytes.Buffer
	for _, p := range result.Parts {
		switch p.Kind {
		case ir.Text:
			text.WriteString(p.Text)
		case ir.Reasoning:
			m.Reasoning += p.Text
		case ir.ToolCall:
			m.ToolCalls = append(m.ToolCalls, toolCall{ID: p.CallID, Type: "function", Function: function{Name: p.Name, Arguments: string(p.Args)}})
		default:
			return nil, fmt.Errorf("unsupported response part %q", p.Kind)
		}
	}
	m.Content, _ = json.Marshal(text.String())
	w := response{ID: id, Model: model, Created: created, Object: "chat.completion", Choices: []choice{{Index: 0, Message: &m, Finish: &result.Stop}}}
	if result.Usage != nil {
		u := result.Usage
		w.Usage = &usage{u.InputTokens, u.OutputTokens, u.TotalTokens}
	}
	return json.Marshal(w)
}
