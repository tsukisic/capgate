package chat

import (
	"encoding/json"

	"github.com/tsukisic/capgate/internal/protocol/ir"
)

type functionDef struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters,omitempty"`
	Strict      *bool           `json:"strict,omitempty"`
}

type toolDef struct {
	Type     string      `json:"type"`
	Function functionDef `json:"function"`
}

type functionCall struct {
	Name      string `json:"name,omitempty"`
	Arguments string `json:"arguments,omitempty"`
}

type toolCall struct {
	Index    *int         `json:"index,omitempty"`
	ID       string       `json:"id,omitempty"`
	Type     string       `json:"type,omitempty"`
	Function functionCall `json:"function"`
}

type functionName struct {
	Name string `json:"name"`
}

type toolChoiceObject struct {
	Type     string       `json:"type"`
	Function functionName `json:"function"`
}

type message struct {
	Role              string          `json:"role,omitempty"`
	Content           json.RawMessage `json:"content,omitempty"`
	Reasoning         string          `json:"reasoning_content,omitempty"`
	ReasoningFallback string          `json:"reasoning,omitempty"`
	ToolCalls         []toolCall      `json:"tool_calls,omitempty"`
	ToolCallID        string          `json:"tool_call_id,omitempty"`
}

func (m message) effectiveReasoning() string {
	if m.Reasoning != "" {
		return m.Reasoning
	}
	return m.ReasoningFallback
}

type imageURL struct {
	URL string `json:"url"`
}

// contentPart reads any array-form content part; build writes textPart or imagePart.
type contentPart struct {
	Type     string    `json:"type"`
	Text     string    `json:"text"`
	ImageURL *imageURL `json:"image_url"`
}

// textPart always writes text, because Chat requires the field even when it is empty.
type textPart struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type imagePart struct {
	Type     string   `json:"type"`
	ImageURL imageURL `json:"image_url"`
}

type streamOptions struct {
	IncludeUsage bool `json:"include_usage"`
}

type request struct {
	ReasoningEffort     ir.ReasoningEffort `json:"reasoning_effort,omitempty"`
	Model               string             `json:"model"`
	PromptCacheKey      string             `json:"prompt_cache_key,omitempty"`
	Messages            []message          `json:"messages"`
	Tools               []toolDef          `json:"tools,omitempty"`
	ToolChoice          json.RawMessage    `json:"tool_choice,omitempty"`
	MaxTokens           int                `json:"max_tokens,omitempty"`
	MaxCompletionTokens int                `json:"max_completion_tokens,omitempty"`
	Temperature         *float64           `json:"temperature,omitempty"`
	TopP                *float64           `json:"top_p,omitempty"`
	ParallelToolCalls   *bool              `json:"parallel_tool_calls,omitempty"`
	Stream              bool               `json:"stream"`
	StreamOptions       *streamOptions     `json:"stream_options,omitempty"`
}
