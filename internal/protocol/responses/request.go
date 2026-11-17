// Package responses implements the Responses protocol over IR.
package responses

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/tsukisic/gateway/internal/protocol/ir"
)

var ErrUnsupportedFeature = errors.New("unsupported_feature")

type Request struct {
	IR     ir.Request
	Custom map[string]bool
}

type requestWire struct {
	Model        string          `json:"model"`
	Instructions string          `json:"instructions"`
	Input        json.RawMessage `json:"input"`
	Previous     json.RawMessage `json:"previous_response_id"`
	Tools        []tool          `json:"tools"`
	ToolChoice   json.RawMessage `json:"tool_choice"`
	MaxTokens    int             `json:"max_output_tokens"`
	Temperature  *float64        `json:"temperature"`
	TopP         *float64        `json:"top_p"`
	Parallel     *bool           `json:"parallel_tool_calls"`
	Stream       bool            `json:"stream"`
	Reasoning    struct {
		Effort ir.ReasoningEffort `json:"effort"`
	} `json:"reasoning"`
}

type inputItem struct {
	Type      string          `json:"type"`
	Role      string          `json:"role,omitempty"`
	Content   json.RawMessage `json:"content,omitempty"`
	CallID    string          `json:"call_id,omitempty"`
	Name      string          `json:"name,omitempty"`
	Arguments string          `json:"arguments,omitempty"`
	Input     string          `json:"input,omitempty"`
	Output    json.RawMessage `json:"output,omitempty"`
}

type inputContentPart struct {
	Type string `json:"type"`
	Text string `json:"text,omitempty"`
	URL  string `json:"image_url,omitempty"`
}

type tool struct {
	Type        string          `json:"type"`
	Name        string          `json:"name,omitempty"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters,omitempty"`
	Strict      *bool           `json:"strict,omitempty"`
	Format      json.RawMessage `json:"format,omitempty"`
}

type namedToolChoice struct {
	Type string `json:"type"`
	Name string `json:"name"`
}

type customArguments struct {
	Input string `json:"input"`
}

// Parse maps Responses wire fields directly to the protocol-neutral request.
func Parse(data []byte) (Request, error) {
	var w requestWire
	r := Request{Custom: map[string]bool{}}
	if err := json.Unmarshal(data, &w); err != nil {
		return r, fmt.Errorf("request: %w", err)
	}
	if w.Model == "" {
		return r, fmt.Errorf("model: required")
	}
	if len(w.Previous) > 0 && string(w.Previous) != "null" {
		return r, fmt.Errorf("previous_response_id: %w", ErrUnsupportedFeature)
	}
	r.IR = ir.Request{Model: w.Model, Stream: w.Stream, MaxTokens: w.MaxTokens, Temperature: w.Temperature, TopP: w.TopP, ParallelToolCalls: w.Parallel, ReasoningEffort: w.Reasoning.Effort}
	messages, err := parseInput(w.Input)
	if err != nil {
		return r, err
	}
	if w.Instructions != "" {
		r.IR.Messages = append(r.IR.Messages, ir.Message{Role: ir.RoleSystem, Parts: []ir.Part{{Kind: ir.PartText, Text: w.Instructions}}})
	}
	r.IR.Messages = append(r.IR.Messages, messages...)
	if len(r.IR.Messages) == 0 {
		return r, fmt.Errorf("input: at least one message required")
	}
	for i, t := range w.Tools {
		parsed, err := parseTool(t)
		if err != nil {
			return r, fmt.Errorf("tools[%d]: %w", i, err)
		}
		r.IR.Tools = append(r.IR.Tools, parsed)
		if t.Type == "custom" {
			r.Custom[t.Name] = true
		}
	}
	r.IR.ToolChoice, err = parseToolChoice(w.ToolChoice)
	return r, err
}

func parseInput(raw json.RawMessage) ([]ir.Message, error) {
	var text string
	if len(raw) > 0 && string(raw) != "null" && json.Unmarshal(raw, &text) == nil {
		return []ir.Message{{Role: ir.RoleUser, Parts: []ir.Part{{Kind: ir.PartText, Text: text}}}}, nil
	}
	var items []inputItem
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, fmt.Errorf("input: %w", err)
	}
	var messages []ir.Message
	consecutiveCalls := false
	for i, it := range items {
		switch it.Type {
		case "reasoning":
			continue
		case "function_call", "custom_tool_call":
			part, err := parseCall(it)
			if err != nil {
				return nil, fmt.Errorf("input[%d]: %w", i, err)
			}
			if !consecutiveCalls {
				messages = append(messages, ir.Message{Role: ir.RoleAssistant})
			}
			last := &messages[len(messages)-1]
			last.Parts = append(last.Parts, part)
			consecutiveCalls = true
		case "function_call_output", "custom_tool_call_output":
			if it.CallID == "" {
				return nil, fmt.Errorf("input[%d].call_id: required", i)
			}
			parts, err := parseContent(it.Output)
			if err != nil {
				return nil, fmt.Errorf("input[%d].output: %w", i, err)
			}
			hasResult := false
			for j := range parts {
				if parts[j].Kind == ir.PartText {
					parts[j].Kind = ir.PartToolResult
					parts[j].CallID = it.CallID
					hasResult = true
				}
			}
			// The call identity travels on a tool-result part, so image-only output gets an empty one.
			if !hasResult {
				parts = append([]ir.Part{{Kind: ir.PartToolResult, CallID: it.CallID}}, parts...)
			}
			messages = append(messages, ir.Message{Role: ir.RoleTool, Parts: parts})
			consecutiveCalls = false
		case "", "message":
			role, err := parseRole(it.Role)
			if err != nil {
				return nil, fmt.Errorf("input[%d].role: %w", i, err)
			}
			parts, err := parseContent(it.Content)
			if err != nil {
				return nil, fmt.Errorf("input[%d].content: %w", i, err)
			}
			messages = append(messages, ir.Message{Role: role, Parts: parts})
			consecutiveCalls = false
		default:
			return nil, fmt.Errorf("input[%d].type %q: %w", i, it.Type, ErrUnsupportedFeature)
		}
	}
	return messages, nil
}

func parseRole(role string) (ir.Role, error) {
	switch role {
	case "system", "developer":
		return ir.RoleSystem, nil
	case "user":
		return ir.RoleUser, nil
	case "assistant":
		return ir.RoleAssistant, nil
	default:
		return "", fmt.Errorf("unsupported value %q", role)
	}
}

func parseContent(raw json.RawMessage) ([]ir.Part, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	var text string
	if json.Unmarshal(raw, &text) == nil {
		return []ir.Part{{Kind: ir.PartText, Text: text}}, nil
	}
	var parts []inputContentPart
	if err := json.Unmarshal(raw, &parts); err != nil {
		return nil, err
	}
	out := make([]ir.Part, 0, len(parts))
	for i, p := range parts {
		switch p.Type {
		case "input_text", "output_text":
			out = append(out, ir.Part{Kind: ir.PartText, Text: p.Text})
		case "input_image":
			if p.URL == "" {
				return nil, fmt.Errorf("[%d].image_url: required", i)
			}
			out = append(out, ir.Part{Kind: ir.PartImage, URL: p.URL})
		default:
			return nil, fmt.Errorf("[%d].type %q: %w", i, p.Type, ErrUnsupportedFeature)
		}
	}
	return out, nil
}

func parseCall(it inputItem) (ir.Part, error) {
	if it.CallID == "" {
		return ir.Part{}, fmt.Errorf("call_id: required")
	}
	if it.Name == "" {
		return ir.Part{}, fmt.Errorf("name: required")
	}
	args := json.RawMessage(it.Arguments)
	if it.Type == "custom_tool_call" {
		args, _ = json.Marshal(customArguments{Input: it.Input})
	} else if len(args) == 0 {
		args = json.RawMessage(`{}`)
	}
	if err := ir.ValidateToolArguments(args); err != nil {
		return ir.Part{}, fmt.Errorf("arguments: %w", err)
	}
	return ir.Part{Kind: ir.PartToolCall, CallID: it.CallID, Name: it.Name, Args: args}, nil
}

func parseTool(t tool) (ir.Tool, error) {
	if t.Type != "function" && t.Type != "custom" {
		return ir.Tool{}, fmt.Errorf("type %q: %w", t.Type, ErrUnsupportedFeature)
	}
	if t.Name == "" {
		return ir.Tool{}, fmt.Errorf("name: required")
	}
	if t.Type == "custom" {
		t.Parameters = json.RawMessage(`{"type":"object","properties":{"input":{"type":"string"}},"required":["input"],"additionalProperties":false}`)
		t.Description += "\nPass the complete free-form tool input in the input string."
		if len(t.Format) > 0 {
			t.Description += "\nInput format: " + string(t.Format)
		}
	}
	return ir.Tool{Name: t.Name, Description: t.Description, Parameters: t.Parameters, Strict: t.Strict}, nil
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
		}
		return nil, fmt.Errorf("tool_choice: unsupported mode %q", mode)
	}
	var named namedToolChoice
	if err := json.Unmarshal(raw, &named); err != nil {
		return nil, fmt.Errorf("tool_choice: %w", err)
	}
	if named.Type != "function" && named.Type != "custom" {
		return nil, fmt.Errorf("tool_choice.type %q: %w", named.Type, ErrUnsupportedFeature)
	}
	if named.Name == "" {
		return nil, fmt.Errorf("tool_choice.name: required")
	}
	return &ir.ToolChoice{Mode: ir.ToolChoiceFunction, Name: named.Name}, nil
}
