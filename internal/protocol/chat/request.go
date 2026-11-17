// Package chat implements Chat Completions codecs over the shared IR.
package chat

import (
	"encoding/json"
	"fmt"

	"github.com/tsukisic/gateway/internal/protocol/ir"
)

type function struct {
	Name        string          `json:"name,omitempty"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters,omitempty"`
	Strict      *bool           `json:"strict,omitempty"`
	Arguments   string          `json:"arguments,omitempty"`
}
type tool struct {
	Type     string   `json:"type"`
	Function function `json:"function"`
}
type toolCall struct {
	Index    *int     `json:"index,omitempty"`
	ID       string   `json:"id,omitempty"`
	Type     string   `json:"type,omitempty"`
	Function function `json:"function"`
}
type message struct {
	Role       string          `json:"role,omitempty"`
	Content    json.RawMessage `json:"content,omitempty"`
	Reasoning  string          `json:"reasoning_content,omitempty"`
	ToolCalls  []toolCall      `json:"tool_calls,omitempty"`
	ToolCallID string          `json:"tool_call_id,omitempty"`
}
type contentPart struct {
	Type     string `json:"type"`
	Text     string `json:"text,omitempty"`
	ImageURL *struct {
		URL string `json:"url"`
	} `json:"image_url,omitempty"`
}
type streamOptions struct {
	IncludeUsage bool `json:"include_usage"`
}
type request struct {
	Model               string          `json:"model"`
	Messages            []message       `json:"messages"`
	Tools               []tool          `json:"tools,omitempty"`
	ToolChoice          json.RawMessage `json:"tool_choice,omitempty"`
	MaxTokens           int             `json:"max_tokens,omitempty"`
	MaxCompletionTokens int             `json:"max_completion_tokens,omitempty"`
	Temperature         *float64        `json:"temperature,omitempty"`
	TopP                *float64        `json:"top_p,omitempty"`
	ParallelToolCalls   *bool           `json:"parallel_tool_calls,omitempty"`
	Stream              bool            `json:"stream"`
	StreamOptions       *streamOptions  `json:"stream_options,omitempty"`
}

func Parse(data []byte) (ir.Request, error) {
	var wire request
	if err := json.Unmarshal(data, &wire); err != nil {
		return ir.Request{}, err
	}
	r := ir.Request{Model: wire.Model, Stream: wire.Stream, MaxTokens: wire.MaxTokens, Temperature: wire.Temperature, TopP: wire.TopP, ParallelToolCalls: wire.ParallelToolCalls}
	if wire.Model == "" || len(wire.Messages) == 0 {
		return r, fmt.Errorf("model and messages required")
	}
	if wire.MaxCompletionTokens != 0 {
		r.MaxTokens = wire.MaxCompletionTokens
	}
	if len(wire.ToolChoice) > 0 && string(wire.ToolChoice) != "null" {
		var mode string
		if json.Unmarshal(wire.ToolChoice, &mode) == nil {
			switch ir.ToolChoiceMode(mode) {
			case ir.ToolAuto, ir.ToolNone, ir.ToolRequired:
				r.ToolChoice = &ir.ToolChoice{Mode: ir.ToolChoiceMode(mode)}
			default:
				return r, fmt.Errorf("invalid tool_choice")
			}
		} else {
			var choice tool
			if err := json.Unmarshal(wire.ToolChoice, &choice); err != nil || choice.Type != "function" || choice.Function.Name == "" {
				return r, fmt.Errorf("invalid function tool_choice")
			}
			r.ToolChoice = &ir.ToolChoice{Mode: ir.ToolFunction, Name: choice.Function.Name}
		}
	}
	for _, t := range wire.Tools {
		if t.Type != "function" || t.Function.Name == "" {
			return r, fmt.Errorf("unsupported tool")
		}
		r.Tools = append(r.Tools, ir.Tool{Name: t.Function.Name, Description: t.Function.Description, Parameters: t.Function.Parameters, Strict: t.Function.Strict})
	}
	for _, m := range wire.Messages {
		switch m.Role {
		case "system", "user", "assistant", "tool":
		default:
			return r, fmt.Errorf("unsupported message role %q", m.Role)
		}
		out := ir.Message{Role: m.Role}
		if len(m.Content) > 0 && string(m.Content) != "null" {
			var text string
			if json.Unmarshal(m.Content, &text) == nil {
				out.Parts = append(out.Parts, ir.Part{Kind: ir.Text, Text: text})
			} else {
				var parts []contentPart
				if err := json.Unmarshal(m.Content, &parts); err != nil {
					return r, err
				}
				for _, p := range parts {
					switch p.Type {
					case "text":
						out.Parts = append(out.Parts, ir.Part{Kind: ir.Text, Text: p.Text})
					case "image_url":
						if p.ImageURL == nil {
							return r, fmt.Errorf("missing image_url")
						}
						out.Parts = append(out.Parts, ir.Part{Kind: ir.Image, URL: p.ImageURL.URL})
					default:
						return r, fmt.Errorf("unsupported content type %q", p.Type)
					}
				}
			}
		}
		if m.Role == "tool" {
			if m.ToolCallID == "" {
				return r, fmt.Errorf("missing tool_call_id")
			}
			for i := range out.Parts {
				if out.Parts[i].Kind == ir.Text {
					out.Parts[i].Kind = ir.ToolResult
					out.Parts[i].CallID = m.ToolCallID
				}
			}
		}
		if m.Reasoning != "" {
			out.Parts = append(out.Parts, ir.Part{Kind: ir.Reasoning, Text: m.Reasoning})
		}
		for _, t := range m.ToolCalls {
			if t.Type != "function" || t.ID == "" || t.Function.Name == "" {
				return r, fmt.Errorf("invalid tool call")
			}
			args := t.Function.Arguments
			if args == "" {
				args = "{}"
			}
			var object map[string]json.RawMessage
			if json.Unmarshal([]byte(args), &object) != nil || object == nil {
				return r, fmt.Errorf("invalid tool arguments")
			}
			out.Parts = append(out.Parts, ir.Part{Kind: ir.ToolCall, CallID: t.ID, Name: t.Function.Name, Args: json.RawMessage(args)})
		}
		r.Messages = append(r.Messages, out)
	}
	return r, nil
}
func Build(r ir.Request) ([]byte, error) {
	w := request{Model: r.Model, Stream: r.Stream, MaxTokens: r.MaxTokens, Temperature: r.Temperature, TopP: r.TopP, ParallelToolCalls: r.ParallelToolCalls}
	if r.Stream {
		w.StreamOptions = &streamOptions{IncludeUsage: true}
	}
	if r.ToolChoice != nil {
		switch r.ToolChoice.Mode {
		case ir.ToolAuto, ir.ToolNone, ir.ToolRequired:
			w.ToolChoice, _ = json.Marshal(r.ToolChoice.Mode)
		case ir.ToolFunction:
			w.ToolChoice, _ = json.Marshal(tool{Type: "function", Function: function{Name: r.ToolChoice.Name}})
		default:
			return nil, fmt.Errorf("invalid tool choice mode")
		}
	}
	for _, t := range r.Tools {
		w.Tools = append(w.Tools, tool{Type: "function", Function: function{Name: t.Name, Description: t.Description, Parameters: t.Parameters, Strict: t.Strict}})
	}
	for _, m := range r.Messages {
		out := message{Role: m.Role}
		var content []contentPart
		for _, p := range m.Parts {
			switch p.Kind {
			case ir.Text:
				content = append(content, contentPart{Type: "text", Text: p.Text})
			case ir.Image:
				content = append(content, contentPart{Type: "image_url", ImageURL: &struct {
					URL string `json:"url"`
				}{p.URL}})
			case ir.Reasoning:
				out.Reasoning += p.Text
			case ir.ToolCall:
				out.ToolCalls = append(out.ToolCalls, toolCall{ID: p.CallID, Type: "function", Function: function{Name: p.Name, Arguments: string(p.Args)}})
			case ir.ToolResult:
				out.ToolCallID = p.CallID
				content = append(content, contentPart{Type: "text", Text: p.Text})
			default:
				return nil, fmt.Errorf("unsupported part kind %q", p.Kind)
			}
		}
		if len(content) == 1 && content[0].Type == "text" {
			out.Content, _ = json.Marshal(content[0].Text)
		} else if len(content) > 0 {
			out.Content, _ = json.Marshal(content)
		} else {
			out.Content = json.RawMessage("null")
		}
		w.Messages = append(w.Messages, out)
	}
	return json.Marshal(w)
}
