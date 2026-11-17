// Package ir defines the shared Chat and Responses protocol vocabulary.
package ir

import (
	"encoding/json"
	"fmt"
	"strings"
)

type PartKind string

const (
	Text       PartKind = "text"
	Image      PartKind = "image"
	ToolCall   PartKind = "tool_call"
	ToolResult PartKind = "tool_result"
	Reasoning  PartKind = "reasoning"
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
type Message struct {
	Role  string
	Parts []Part
}
type ToolChoiceMode string

const (
	ToolAuto     ToolChoiceMode = "auto"
	ToolNone     ToolChoiceMode = "none"
	ToolRequired ToolChoiceMode = "required"
	ToolFunction ToolChoiceMode = "function"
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
type Request struct {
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
	Start EventKind = iota
	TextDelta
	ReasoningDelta
	ToolCallStart
	ToolArgsDelta
	Stop
	UsageEvent
	Error
)

type Usage struct {
	InputTokens  int64
	OutputTokens int64
	TotalTokens  int64
}
type Event struct {
	Kind   EventKind
	Index  int
	Text   string
	CallID string
	Name   string
	Stop   string
	Usage  Usage
}
type Result struct {
	Parts []Part
	Stop  string
	Usage *Usage
}

// Collector assembles events; tool indexes address independent argument buffers.
// Its zero value is ready to use. A collector belongs to one response.
type Collector struct {
	result Result
	tools  map[int]int
	args   map[int]*strings.Builder
	text   strings.Builder
	textAt int
	err    error
}

func (c *Collector) flush() {
	if c.textAt > 0 {
		c.result.Parts[c.textAt-1].Text = c.text.String()
		c.text.Reset()
		c.textAt = 0
	}
}
func (c *Collector) Add(e Event) {
	switch e.Kind {
	case TextDelta, ReasoningDelta:
		kind := Text
		if e.Kind == ReasoningDelta {
			kind = Reasoning
		}
		n := len(c.result.Parts)
		if n == 0 || c.result.Parts[n-1].Kind != kind {
			c.flush()
			c.result.Parts = append(c.result.Parts, Part{Kind: kind})
			n++
		}
		if c.textAt != n {
			c.flush()
			c.text.WriteString(c.result.Parts[n-1].Text)
			c.textAt = n
		}
		c.text.WriteString(e.Text)
	case ToolCallStart:
		c.flush()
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
		c.result.Parts = append(c.result.Parts, Part{Kind: ToolCall, CallID: e.CallID, Name: e.Name})
	case ToolArgsDelta:
		b := c.args[e.Index]
		if b == nil {
			c.err = fmt.Errorf("arguments before tool start at index %d", e.Index)
			return
		}
		b.WriteString(e.Text)
	case Stop:
		c.result.Stop = e.Stop
	case UsageEvent:
		u := e.Usage
		c.result.Usage = &u
	case Error:
		c.err = fmt.Errorf("upstream: %s", e.Text)
	}
}
func (c *Collector) Result() (Result, error) {
	c.flush()
	for index, position := range c.tools {
		args := c.args[index].String()
		if args == "" {
			args = "{}"
		}
		c.result.Parts[position].Args = json.RawMessage(args)
	}
	return c.result, c.err
}
