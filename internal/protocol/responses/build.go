package responses

import (
	"encoding/json"
	"strings"

	"github.com/tsukisic/capgate/internal/protocol/ir"
)

type upstreamRequest struct {
	Model          string             `json:"model"`
	PromptCacheKey string             `json:"prompt_cache_key,omitempty"`
	Instructions   string             `json:"instructions,omitempty"`
	Input          []inputItem        `json:"input"`
	Tools          []tool             `json:"tools,omitempty"`
	ToolChoice     json.RawMessage    `json:"tool_choice,omitempty"`
	MaxTokens      int                `json:"max_output_tokens,omitempty"`
	Temperature    *float64           `json:"temperature,omitempty"`
	TopP           *float64           `json:"top_p,omitempty"`
	Parallel       *bool              `json:"parallel_tool_calls,omitempty"`
	Reasoning      *upstreamReasoning `json:"reasoning,omitempty"`
	Stream         bool               `json:"stream"`
	Store          bool               `json:"store"`
}

type upstreamReasoning struct {
	Effort ir.ReasoningEffort `json:"effort"`
}

func Build(r ir.Request) ([]byte, error) {
	w := upstreamRequest{Model: r.Model, PromptCacheKey: r.PromptCacheKey, Stream: r.Stream, Input: []inputItem{}, MaxTokens: r.MaxTokens, Temperature: r.Temperature, TopP: r.TopP, Parallel: r.ParallelToolCalls}
	var instructions []string
	for _, m := range r.Messages {
		if m.Role == ir.RoleSystem {
			for _, part := range m.Parts {
				if part.Kind == ir.PartText {
					instructions = append(instructions, part.Text)
				}
			}
			continue
		}
		w.Input = append(w.Input, buildInput(m)...)
	}
	w.Instructions = strings.Join(instructions, "\n\n")
	for _, t := range r.Tools {
		w.Tools = append(w.Tools, tool{Type: "function", Name: t.Name, Description: t.Description, Parameters: t.Parameters, Strict: t.Strict})
	}
	if r.ReasoningEffort != "" {
		w.Reasoning = &upstreamReasoning{Effort: r.ReasoningEffort}
	}
	if r.ToolChoice != nil {
		if r.ToolChoice.Mode == ir.ToolChoiceFunction {
			w.ToolChoice, _ = json.Marshal(namedToolChoice{Type: "function", Name: r.ToolChoice.Name})
		} else {
			w.ToolChoice, _ = json.Marshal(r.ToolChoice.Mode)
		}
	}
	return json.Marshal(w)
}

// textContent always writes text, because Responses requires the field even when it is empty.
type textContent struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type imageContent struct {
	Type string `json:"type"`
	URL  string `json:"image_url"`
}

func buildInput(m ir.Message) []inputItem {
	if m.Role == ir.RoleTool {
		return []inputItem{buildToolOutput(m.Parts)}
	}
	var items []inputItem
	var content []any
	flush := func() {
		if len(content) == 0 {
			return
		}
		raw, _ := json.Marshal(content)
		items = append(items, inputItem{Type: "message", Role: string(m.Role), Content: raw})
		content = nil
	}
	for _, p := range m.Parts {
		switch p.Kind {
		case ir.PartText:
			kind := "input_text"
			if m.Role == ir.RoleAssistant {
				kind = "output_text"
			}
			content = append(content, textContent{Type: kind, Text: p.Text})
		case ir.PartImage:
			content = append(content, imageContent{Type: "input_image", URL: p.URL})
		case ir.PartToolCall:
			flush()
			items = append(items, inputItem{Type: "function_call", CallID: p.CallID, Name: p.Name, Arguments: string(p.Args)})
		}
	}
	flush()
	return items
}

func buildToolOutput(parts []ir.Part) inputItem {
	item := inputItem{Type: "function_call_output"}
	var content []any
	var text strings.Builder
	hasImage := false
	for _, p := range parts {
		switch p.Kind {
		case ir.PartToolResult:
			item.CallID = p.CallID
			text.WriteString(p.Text)
			content = append(content, textContent{Type: "input_text", Text: p.Text})
		case ir.PartImage:
			hasImage = true
			content = append(content, imageContent{Type: "input_image", URL: p.URL})
		}
	}
	if hasImage {
		item.Output, _ = json.Marshal(content)
	} else {
		item.Output, _ = json.Marshal(text.String())
	}
	return item
}
