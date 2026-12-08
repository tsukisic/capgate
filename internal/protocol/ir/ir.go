// Package ir defines the shared Chat and Responses protocol vocabulary.
package ir

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"strconv"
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
	PromptCacheKey    string
	Messages          []Message
	Tools             []Tool
	ToolChoice        *ToolChoice
	MaxTokens         int
	Temperature       *float64
	TopP              *float64
	ParallelToolCalls *bool
	Stream            bool
}

const (
	// imageTokenEstimate bounds visual token reservation so base64 image payloads
	// are not mistaken for hundreds of thousands of text tokens during admission.
	imageTokenEstimate    int64 = 1000
	messageOverheadTokens int64 = 4
	toolOverheadTokens    int64 = 8
	partOverheadTokens    int64 = 4
)

// InToolLoop reports whether the request ends with a tool result message,
// meaning the caller is mid-turn returning tool outputs to the model.
func (r Request) InToolLoop() bool {
	if len(r.Messages) == 0 {
		return false
	}
	last := r.Messages[len(r.Messages)-1]
	if last.Role == RoleTool {
		return true
	}
	for _, p := range last.Parts {
		if p.Kind == PartToolResult {
			return true
		}
	}
	return false
}

// AffinityFingerprint derives a protocol-agnostic, 16-hex-char SHA-256 prefix
// fingerprint from the stable conversation prefix (system messages, tool
// definitions, and the first user message). Clients that do not send an
// explicit prompt_cache_key or X-Trace-Id still map consecutive turns of the
// same conversation to the same fingerprint across Chat and Responses.
func (r Request) AffinityFingerprint() string {
	h := sha256.New()
	hasContent := false
	for _, m := range r.Messages {
		if m.Role != RoleSystem {
			continue
		}
		hasContent = true
		writeHashTag(h, "sys")
		for _, p := range m.Parts {
			writeHashPart(h, p)
		}
	}
	for _, t := range r.Tools {
		hasContent = true
		writeHashTag(h, "tool")
		writeHashField(h, t.Name)
		writeHashField(h, t.Description)
		writeHashField(h, compactJSON(t.Parameters))
		if t.Strict == nil {
			writeHashField(h, "nil")
		} else if *t.Strict {
			writeHashField(h, "true")
		} else {
			writeHashField(h, "false")
		}
	}
	for _, m := range r.Messages {
		if m.Role != RoleUser {
			continue
		}
		hasContent = true
		writeHashTag(h, "u0")
		for _, p := range m.Parts {
			writeHashPart(h, p)
		}
		break
	}
	if !hasContent {
		return ""
	}
	sum := h.Sum(nil)
	return hex.EncodeToString(sum[:8])
}

// EstimateInputTokens returns a conservative semantic input token estimate over
// the parsed IR messages and tool definitions. Images use a fixed visual token
// budget rather than raw base64 byte length, and shared tool-result call IDs
// are counted once per distinct ID within a message.
func (r Request) EstimateInputTokens() int64 {
	var total int64
	for _, m := range r.Messages {
		total += messageOverheadTokens
		var lastResultCallID string
		for _, p := range m.Parts {
			switch p.Kind {
			case PartImage:
				total += imageTokenEstimate
			case PartToolCall:
				total += partOverheadTokens +
					estimateTextTokens(p.CallID) +
					estimateTextTokens(p.Name) +
					estimateTextTokens(string(p.Args))
			case PartToolResult:
				total += partOverheadTokens + estimateTextTokens(p.Text)
				if p.CallID != "" && p.CallID != lastResultCallID {
					total += estimateTextTokens(p.CallID)
					lastResultCallID = p.CallID
				}
			default:
				total += estimateTextTokens(p.Text)
			}
		}
	}
	for _, t := range r.Tools {
		total += toolOverheadTokens +
			estimateTextTokens(t.Name) +
			estimateTextTokens(t.Description) +
			estimateTextTokens(string(t.Parameters))
	}
	if total == 0 && len(r.Messages) > 0 {
		return 1
	}
	return total
}

// EstimateInputTokensWithRaw combines semantic IR estimation with a raw-body
// floor that excludes base64 image URL bytes and substitutes imageTokenEstimate
// per image. This prevents base64 image inflation while ensuring same-protocol
// passthrough fields outside IR (such as response_format.json_schema or
// Responses text.format) cannot bypass TPM or wallet reservation.
func (r Request) EstimateInputTokensWithRaw(rawBodyBytes int64) int64 {
	irEst := r.EstimateInputTokens()
	if rawBodyBytes <= 0 {
		return irEst
	}
	var imageCount, imageURLBytes int64
	for _, m := range r.Messages {
		for _, p := range m.Parts {
			if p.Kind == PartImage {
				imageCount++
				imageURLBytes += int64(len(p.URL))
			}
		}
	}
	nonImageBytes := max(rawBodyBytes-imageURLBytes, 0)
	rawFloor := nonImageBytes/3 + imageCount*imageTokenEstimate
	return max(irEst, rawFloor)
}

func estimateTextTokens(s string) int64 {
	if s == "" {
		return 0
	}
	var asciiBytes, nonASCIIRunes int64
	for _, r := range s {
		if r < 0x80 {
			asciiBytes++
		} else {
			nonASCIIRunes++
		}
	}
	return (asciiBytes+2)/3 + nonASCIIRunes
}

func writeHashTag(h hash.Hash, tag string) {
	_, _ = h.Write([]byte(tag))
	_, _ = h.Write([]byte{0})
}

func writeHashField(h hash.Hash, value string) {
	_, _ = h.Write([]byte(strconv.Itoa(len(value))))
	_, _ = h.Write([]byte{':'})
	_, _ = h.Write([]byte(value))
	_, _ = h.Write([]byte{0})
}

func writeHashPart(h hash.Hash, p Part) {
	writeHashField(h, string(p.Kind))
	switch p.Kind {
	case PartImage:
		writeHashField(h, p.URL)
	case PartToolCall:
		writeHashField(h, p.CallID)
		writeHashField(h, p.Name)
		writeHashField(h, compactJSON(p.Args))
	case PartToolResult:
		writeHashField(h, p.CallID)
		writeHashField(h, p.Text)
	default:
		writeHashField(h, p.Text)
	}
}

func compactJSON(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, raw); err != nil {
		return strings.TrimSpace(string(raw))
	}
	return buf.String()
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
	Kind      EventKind
	Index     int
	Text      string
	ErrorType string
	ErrorCode string
	CallID    string
	Name      string
	Stop      StopReason
	Usage     Usage
}

// IsRateLimitError reports whether an EventError indicates upstream rate limiting.
func (e Event) IsRateLimitError() bool {
	if e.Kind != EventError {
		return false
	}
	return isRateLimitErrorToken(e.ErrorType) || isRateLimitErrorToken(e.ErrorCode)
}

func isRateLimitErrorToken(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "rate_limit_error", "rate_limit_exceeded", "rate_limit", "too_many_requests", "tokens_limit_reached", "requests_limit_reached":
		return true
	default:
		return false
	}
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
