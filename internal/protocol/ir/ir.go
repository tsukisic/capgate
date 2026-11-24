// Package ir defines the shared Chat and Responses protocol vocabulary.
package ir

import (
	"encoding/json"
	"fmt"
	"strings"
)

type PartKind string

const (
	PartText       PartKind = "text"
	PartImage      PartKind = "image"
	PartToolCall   PartKind = "tool_call"
	PartToolResult PartKind = "tool_result"
	PartReasoning  PartKind = "reasoning"
)

type Part struct {
	Kind    PartKind
	Text    string
	URL     string
	CallID  string
	Name    string
	Args    json.RawMessage
	IsError bool
}

type Role string

const (
	RoleSystem    Role = "system"
	RoleUser      Role = "user"
	RoleAssistant Role = "assistant"
	RoleTool      Role = "tool"
)

type StopReason string

const (
	StopReasonStop          StopReason = "stop"
	StopReasonLength        StopReason = "length"
	StopReasonToolCalls     StopReason = "tool_calls"
	StopReasonContentFilter StopReason = "content_filter"
)

type Message struct {
	Role  Role
	Parts []Part
}

type ToolChoiceMode string

const (
	ToolChoiceAuto     ToolChoiceMode = "auto"
	ToolChoiceNone     ToolChoiceMode = "none"
	ToolChoiceRequired ToolChoiceMode = "required"
	ToolChoiceFunction ToolChoiceMode = "function"
)

type ToolChoice struct {
	Mode ToolChoiceMode
	Name string
}

type Tool struct {
	Name        string
	Description string
	Parameters  json.RawMessage
	Strict      *bool
}

type ReasoningEffort string

type Request struct {
	ReasoningEffort   ReasoningEffort
	Model             string
	Messages          []Message
	Tools             []Tool
	ToolChoice        *ToolChoice
	MaxTokens         int
	Temperature       *float64
	TopP              *float64
	ParallelToolCalls *bool
	Stream            bool
}

type EventKind int

const (
	EventStart EventKind = iota
	EventTextDelta
	EventReasoningDelta
	EventToolCallStart
	EventToolArgsDelta
	EventStop
	EventUsage
	EventError
)

type Usage struct {
	InputTokens     int64
	OutputTokens    int64
	TotalTokens     int64
	CachedTokens    *int64
	ReasoningTokens *int64
}

type Event struct {
	Kind   EventKind
	Index  int
	Text   string
	CallID string
	Name   string
	Stop   StopReason
	Usage  Usage
}

// StartsOutput reports whether this event exposes effective content to the client.
func (e Event) StartsOutput() bool {
	return e.Kind == EventToolCallStart || ((e.Kind == EventTextDelta || e.Kind == EventReasoningDelta) && e.Text != "")
}

type Result struct {
	Parts []Part
	Stop  StopReason
	Usage *Usage
}

// Collector assembles events; tool indexes address independent argument buffers.
// Its zero value is ready to use. A collector belongs to one response.
type Collector struct {
	result   Result
	tools    map[int]int
	args     map[int]*strings.Builder
	openText *openTextPart
	err      error
}

// openTextPart keeps the position and accumulated text of the current text or reasoning part.
// A Builder avoids copying the entire answer for every delta.
type openTextPart struct {
	index int
	text  strings.Builder
}

func (c *Collector) closeText() {
	if c.openText == nil {
		return
	}
	c.result.Parts[c.openText.index].Text = c.openText.text.String()
	c.openText = nil
}

func (c *Collector) appendText(kind PartKind, text string) {
	if c.openText == nil || c.result.Parts[c.openText.index].Kind != kind {
		c.closeText()
		c.openText = &openTextPart{index: len(c.result.Parts)}
		c.result.Parts = append(c.result.Parts, Part{Kind: kind})
	}
	c.openText.text.WriteString(text)
}

func (c *Collector) Add(e Event) {
	switch e.Kind {
	case EventTextDelta, EventReasoningDelta:
		kind := PartText
		if e.Kind == EventReasoningDelta {
			kind = PartReasoning
		}
		c.appendText(kind, e.Text)
	case EventToolCallStart:
		c.closeText()
		if c.tools == nil {
			c.tools = make(map[int]int)
			c.args = make(map[int]*strings.Builder)
		}
		if _, exists := c.tools[e.Index]; exists {
			c.err = fmt.Errorf("duplicate tool index %d", e.Index)
			return
		}
		c.tools[e.Index] = len(c.result.Parts)
		c.args[e.Index] = &strings.Builder{}
		c.result.Parts = append(c.result.Parts, Part{Kind: PartToolCall, CallID: e.CallID, Name: e.Name})
	case EventToolArgsDelta:
		b := c.args[e.Index]
		if b == nil {
			c.err = fmt.Errorf("arguments before tool start at index %d", e.Index)
			return
		}
		b.WriteString(e.Text)
	case EventStop:
		c.result.Stop = e.Stop
	case EventUsage:
		u := e.Usage
		c.result.Usage = &u
	case EventError:
		c.err = fmt.Errorf("upstream: %s", e.Text)
	}
}

func (c *Collector) Result() (Result, error) {
	if c.openText != nil {
		c.result.Parts[c.openText.index].Text = c.openText.text.String()
	}
	for index, position := range c.tools {
		args := c.args[index].String()
		if args == "" {
			args = "{}"
		}
		c.result.Parts[position].Args = json.RawMessage(args)
	}
	return c.result, c.err
}

// ValidateToolArguments checks the shared object-shaped function argument contract.
func ValidateToolArguments(args json.RawMessage) error {
	var object map[string]json.RawMessage
	if json.Unmarshal(args, &object) != nil || object == nil {
		return fmt.Errorf("expected JSON object")
	}
	return nil
}

// ToolResultParts marks the text parts of a tool message as results of callID. Output without
// text gets an empty result part first, because the call identity travels on a tool-result part.
func ToolResultParts(parts []Part, callID string) []Part {
	hasResult := false
	for i := range parts {
		if parts[i].Kind == PartText {
			parts[i].Kind = PartToolResult
			parts[i].CallID = callID
			hasResult = true
		}
	}
	if !hasResult {
		parts = append([]Part{{Kind: PartToolResult, CallID: callID}}, parts...)
	}
	return parts
}
