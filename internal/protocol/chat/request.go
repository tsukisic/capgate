// Package chat implements Chat Completions codecs over the shared IR.
package chat

import (
	"encoding/json"
	"fmt"

	"github.com/tsukisic/gateway/internal/protocol/ir"
)

func Parse(data []byte) (ir.Request, error) {
	var options struct {
		StreamOptions map[string]json.RawMessage `json:"stream_options"`
	}
	if err := json.Unmarshal(data, &options); err != nil {
		return ir.Request{}, fmt.Errorf("request.stream_options: %w", err)
	}
	var wire request
	if err := json.Unmarshal(data, &wire); err != nil {
		return ir.Request{}, fmt.Errorf("request: %w", err)
	}
	if wire.Model == "" {
		return ir.Request{}, fmt.Errorf("model: required")
	}
	if len(wire.Messages) == 0 {
		return ir.Request{}, fmt.Errorf("messages: required")
	}
	r := ir.Request{
		ReasoningEffort:   wire.ReasoningEffort,
		Model:             wire.Model,
		Stream:            wire.Stream,
		MaxTokens:         wire.MaxTokens,
		Temperature:       wire.Temperature,
		TopP:              wire.TopP,
		ParallelToolCalls: wire.ParallelToolCalls,
	}
	if wire.MaxCompletionTokens != 0 {
		r.MaxTokens = wire.MaxCompletionTokens
	}
	var err error
	r.ToolChoice, err = parseToolChoice(wire.ToolChoice)
	if err != nil {
		return r, fmt.Errorf("tool_choice: %w", err)
	}
	r.Tools, err = parseTools(wire.Tools)
	if err != nil {
		return r, err
	}
	for i, m := range wire.Messages {
		parsed, err := parseMessage(m)
		if err != nil {
			return r, fmt.Errorf("messages[%d]: %w", i, err)
		}
		r.Messages = append(r.Messages, parsed)
	}
	return r, nil
}

func parseToolChoice(raw json.RawMessage) (*ir.ToolChoice, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	var mode ir.ToolChoiceMode
	if json.Unmarshal(raw, &mode) == nil {
		switch mode {
		case ir.ToolChoiceAuto, ir.ToolChoiceNone, ir.ToolChoiceRequired:
			return &ir.ToolChoice{Mode: mode}, nil
		default:
			return nil, fmt.Errorf("unsupported mode %q", mode)
		}
	}
	var choice toolChoiceObject
	if err := json.Unmarshal(raw, &choice); err != nil {
		return nil, err
	}
	if choice.Type != "function" {
		return nil, fmt.Errorf("type: expected function")
	}
	if choice.Function.Name == "" {
		return nil, fmt.Errorf("function.name: required")
	}
	return &ir.ToolChoice{Mode: ir.ToolChoiceFunction, Name: choice.Function.Name}, nil
}

func parseTools(tools []toolDef) ([]ir.Tool, error) {
	var out []ir.Tool
	for i, t := range tools {
		if t.Type != "function" {
			return nil, fmt.Errorf("tools[%d].type: expected function", i)
		}
		if t.Function.Name == "" {
			return nil, fmt.Errorf("tools[%d].function.name: required", i)
		}
		out = append(out, ir.Tool{Name: t.Function.Name, Description: t.Function.Description, Parameters: t.Function.Parameters, Strict: t.Function.Strict})
	}
	return out, nil
}

func parseRole(role string) (ir.Role, error) {
	switch role {
	case "system", "developer":
		return ir.RoleSystem, nil
	case "user":
		return ir.RoleUser, nil
	case "assistant":
		return ir.RoleAssistant, nil
	case "tool":
		return ir.RoleTool, nil
	default:
		return "", fmt.Errorf("role: unsupported value %q", role)
	}
}

func parseMessage(m message) (ir.Message, error) {
	role, err := parseRole(m.Role)
	if err != nil {
		return ir.Message{}, err
	}
	parts, err := parseContent(m.Content)
	if err != nil {
		return ir.Message{}, fmt.Errorf("content: %w", err)
	}
	if role == ir.RoleTool {
		parts, err = parseToolResult(parts, m.ToolCallID)
		if err != nil {
			return ir.Message{}, err
		}
	}
	if m.Reasoning != "" {
		parts = append(parts, ir.Part{Kind: ir.PartReasoning, Text: m.Reasoning})
	}
	calls, err := parseToolCalls(m.ToolCalls)
	if err != nil {
		return ir.Message{}, err
	}
	return ir.Message{Role: role, Parts: append(parts, calls...)}, nil
}

func parseContent(raw json.RawMessage) ([]ir.Part, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	var text string
	if json.Unmarshal(raw, &text) == nil {
		return []ir.Part{{Kind: ir.PartText, Text: text}}, nil
	}
	var content []contentPart
	if err := json.Unmarshal(raw, &content); err != nil {
		return nil, err
	}
	var parts []ir.Part
	for i, p := range content {
		switch p.Type {
		case "text":
			parts = append(parts, ir.Part{Kind: ir.PartText, Text: p.Text})
		case "image_url":
			if p.ImageURL == nil || p.ImageURL.URL == "" {
				return nil, fmt.Errorf("[%d].image_url.url: required", i)
			}
			parts = append(parts, ir.Part{Kind: ir.PartImage, URL: p.ImageURL.URL})
		default:
			return nil, fmt.Errorf("[%d].type: unsupported value %q", i, p.Type)
		}
	}
	return parts, nil
}

func parseToolResult(parts []ir.Part, callID string) ([]ir.Part, error) {
	if callID == "" {
		return nil, fmt.Errorf("tool_call_id: required")
	}
	if len(parts) == 0 {
		return []ir.Part{{Kind: ir.PartToolResult, CallID: callID}}, nil
	}
	for i := range parts {
		if parts[i].Kind == ir.PartText {
			parts[i].Kind = ir.PartToolResult
			parts[i].CallID = callID
		}
	}
	return parts, nil
}

func parseToolCalls(calls []toolCall) ([]ir.Part, error) {
	var parts []ir.Part
	for i, t := range calls {
		if t.Type != "function" {
			return nil, fmt.Errorf("tool_calls[%d].type: expected function", i)
		}
		if t.ID == "" {
			return nil, fmt.Errorf("tool_calls[%d].id: required", i)
		}
		if t.Function.Name == "" {
			return nil, fmt.Errorf("tool_calls[%d].function.name: required", i)
		}
		args := t.Function.Arguments
		if args == "" {
			args = "{}"
		}
		if ir.ValidateToolArguments(json.RawMessage(args)) != nil {
			return nil, fmt.Errorf("tool_calls[%d].function.arguments: expected JSON object", i)
		}
		parts = append(parts, ir.Part{Kind: ir.PartToolCall, CallID: t.ID, Name: t.Function.Name, Args: json.RawMessage(args)})
	}
	return parts, nil
}

func Build(r ir.Request) ([]byte, error) {
	choice, err := buildToolChoice(r.ToolChoice)
	if err != nil {
		return nil, fmt.Errorf("tool_choice: %w", err)
	}
	w := request{
		ReasoningEffort:   r.ReasoningEffort,
		Model:             r.Model,
		Stream:            r.Stream,
		MaxTokens:         r.MaxTokens,
		Temperature:       r.Temperature,
		TopP:              r.TopP,
		ParallelToolCalls: r.ParallelToolCalls,
		ToolChoice:        choice,
		Tools:             buildTools(r.Tools),
	}
	if r.Stream {
		w.StreamOptions = &streamOptions{IncludeUsage: true}
	}
	for i, m := range r.Messages {
		built, err := buildMessage(m)
		if err != nil {
			return nil, fmt.Errorf("messages[%d]: %w", i, err)
		}
		w.Messages = append(w.Messages, built)
	}
	body, err := json.Marshal(w)
	if err != nil {
		return nil, fmt.Errorf("request: %w", err)
	}
	return body, nil
}

func buildToolChoice(choice *ir.ToolChoice) (json.RawMessage, error) {
	if choice == nil {
		return nil, nil
	}
	switch choice.Mode {
	case ir.ToolChoiceAuto, ir.ToolChoiceNone, ir.ToolChoiceRequired:
		return json.Marshal(choice.Mode)
	case ir.ToolChoiceFunction:
		return json.Marshal(toolChoiceObject{Type: "function", Function: functionName{Name: choice.Name}})
	default:
		return nil, fmt.Errorf("unsupported mode %q", choice.Mode)
	}
}

func buildTools(tools []ir.Tool) []toolDef {
	var out []toolDef
	for _, t := range tools {
		out = append(out, toolDef{Type: "function", Function: functionDef{Name: t.Name, Description: t.Description, Parameters: t.Parameters, Strict: t.Strict}})
	}
	return out
}

func buildMessage(m ir.Message) (message, error) {
	content, err := buildContent(m.Parts)
	if err != nil {
		return message{}, fmt.Errorf("content: %w", err)
	}
	out := message{Role: string(m.Role), Content: content}
	for _, p := range m.Parts {
		switch p.Kind {
		case ir.PartReasoning:
			out.Reasoning += p.Text
		case ir.PartToolCall:
			out.ToolCalls = append(out.ToolCalls, toolCall{ID: p.CallID, Type: "function", Function: functionCall{Name: p.Name, Arguments: string(p.Args)}})
		case ir.PartToolResult:
			out.ToolCallID = p.CallID
		}
	}
	return out, nil
}

func buildContent(parts []ir.Part) (json.RawMessage, error) {
	var content []any
	for i, p := range parts {
		switch p.Kind {
		case ir.PartText, ir.PartToolResult:
			content = append(content, textPart{Type: "text", Text: p.Text})
		case ir.PartImage:
			content = append(content, imagePart{Type: "image_url", ImageURL: imageURL{URL: p.URL}})
		case ir.PartReasoning, ir.PartToolCall: // These parts have dedicated message fields.
		default:
			return nil, fmt.Errorf("parts[%d].kind: unsupported value %q", i, p.Kind)
		}
	}
	if len(content) == 0 {
		return json.RawMessage("null"), nil
	}
	if only, ok := content[0].(textPart); ok && len(content) == 1 {
		return json.Marshal(only.Text)
	}
	return json.Marshal(content)
}
