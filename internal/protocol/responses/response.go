package responses

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/tsukisic/gateway/internal/protocol/ir"
)

type itemKind string

const (
	itemMessage   itemKind = "message"
	itemReasoning itemKind = "reasoning"
	itemFunction  itemKind = "function_call"
	itemCustom    itemKind = "custom_tool_call"
)

type responseStatus string

const (
	responseFailed     responseStatus = "failed"
	responseInProgress responseStatus = "in_progress"
	responseCompleted  responseStatus = "completed"
	responseIncomplete responseStatus = "incomplete"
)

type incompleteDetails struct {
	Reason string `json:"reason"`
}

type responseUsage struct {
	Input         *int64         `json:"input_tokens"`
	Output        *int64         `json:"output_tokens"`
	Total         int64          `json:"total_tokens"`
	InputDetails  *inputDetails  `json:"input_tokens_details,omitempty"`
	OutputDetails *outputDetails `json:"output_tokens_details,omitempty"`
}

type inputDetails struct {
	CachedTokens *int64 `json:"cached_tokens"`
}

type outputDetails struct {
	ReasoningTokens *int64 `json:"reasoning_tokens"`
}

type responseWire struct {
	ID         string             `json:"id"`
	Object     string             `json:"object"`
	Created    int64              `json:"created_at"`
	Model      string             `json:"model"`
	Status     responseStatus     `json:"status"`
	Output     []outputWire       `json:"output"`
	Error      *errorDetail       `json:"error"`
	Incomplete *incompleteDetails `json:"incomplete_details"`
	Usage      *responseUsage     `json:"usage,omitempty"`
}

type outputWire interface{ outputID() string }

type itemBase struct {
	ID     string         `json:"id"`
	Type   itemKind       `json:"type"`
	Status responseStatus `json:"status"`
}

func (b itemBase) outputID() string { return b.ID }

type outputText struct {
	Type        string   `json:"type"`
	Text        string   `json:"text"`
	Annotations []string `json:"annotations"`
}

type summaryText struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type messageItem struct {
	itemBase
	Role    string       `json:"role"`
	Content []outputText `json:"content"`
}

type reasoningItem struct {
	itemBase
	Summary []summaryText `json:"summary"`
}

type functionItem struct {
	itemBase
	CallID    string `json:"call_id"`
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

type customItem struct {
	itemBase
	CallID string `json:"call_id"`
	Name   string `json:"name"`
	Input  string `json:"input"`
}

type eventMeta struct {
	Type     string `json:"type"`
	Sequence int    `json:"sequence_number"`
}

func (m *eventMeta) setMeta(kind string, sequence int) { m.Type = kind; m.Sequence = sequence }

type wireEvent interface{ setMeta(string, int) }

type responseEvent struct {
	eventMeta
	Response responseWire `json:"response"`
}

type itemEvent struct {
	eventMeta
	Index int        `json:"output_index"`
	Item  outputWire `json:"item"`
}

type contentLocation struct {
	ItemID       string `json:"item_id"`
	Index        int    `json:"output_index"`
	ContentIndex *int   `json:"content_index,omitempty"`
	SummaryIndex *int   `json:"summary_index,omitempty"`
}

type deltaEvent struct {
	eventMeta
	contentLocation
	Delta string `json:"delta"`
}

type textDoneEvent struct {
	eventMeta
	contentLocation
	Text string `json:"text"`
}

type argumentsDoneEvent struct {
	eventMeta
	contentLocation
	Arguments string `json:"arguments"`
}

type customDoneEvent struct {
	eventMeta
	contentLocation
	Input string `json:"input"`
}

type partWire interface{ partType() string }

func (p outputText) partType() string { return p.Type }

func (p summaryText) partType() string { return p.Type }

type partEvent struct {
	eventMeta
	contentLocation
	Part partWire `json:"part"`
}

type outputItem struct {
	kind   itemKind
	id     string
	index  int
	callID string
	name   string
	text   strings.Builder
	closed bool
	// incomplete marks a custom tool call whose arguments did not form a complete {"input": ...} object,
	// as when the upstream stops at its output-token limit mid-call.
	incomplete  bool
	customInput string
}

func (it *outputItem) wire() outputWire {
	status := responseInProgress
	if it.closed {
		status = responseCompleted
	}
	if it.incomplete {
		status = responseIncomplete
	}
	base := itemBase{ID: it.id, Type: it.kind, Status: status}
	switch it.kind {
	case itemMessage:
		return messageItem{itemBase: base, Role: "assistant", Content: []outputText{it.textPart()}}
	case itemReasoning:
		return reasoningItem{itemBase: base, Summary: []summaryText{it.summaryPart()}}
	case itemCustom:
		return customItem{itemBase: base, CallID: it.callID, Name: it.name, Input: it.customInput}
	default:
		return functionItem{itemBase: base, CallID: it.callID, Name: it.name, Arguments: it.text.String()}
	}
}

func (it *outputItem) textPart() outputText {
	return outputText{Type: "output_text", Text: it.text.String(), Annotations: []string{}}
}

func (it *outputItem) summaryPart() summaryText {
	return summaryText{Type: "summary_text", Text: it.text.String()}
}

func (it *outputItem) location() contentLocation {
	loc := contentLocation{ItemID: it.id, Index: it.index}
	zero := 0
	if it.kind == itemMessage {
		loc.ContentIndex = &zero
	}
	if it.kind == itemReasoning {
		loc.SummaryIndex = &zero
	}
	return loc
}

// finish closes the item. A custom call whose arguments are not a complete JSON object
// becomes an incomplete item with empty input, so the response still reaches the client.
func (it *outputItem) finish() {
	if it.kind == itemCustom {
		var args customArguments
		if err := json.Unmarshal([]byte(it.text.String()), &args); err != nil {
			it.incomplete = true
		} else {
			it.customInput = args.Input
		}
	}
	it.closed = true
}

type Encoder struct {
	writer    io.Writer
	id        string
	model     string
	created   int64
	custom    map[string]bool
	sequence  int
	items     []*outputItem
	tools     map[int]*outputItem
	current   *outputItem
	collector ir.Collector
	started   bool
	err       error
}

func NewEncoder(w io.Writer, requestID, model string, created int64, custom map[string]bool) *Encoder {
	return &Encoder{writer: w, id: "resp_" + requestID, model: model, created: created, custom: custom, tools: map[int]*outputItem{}}
}

// send emits one numbered Responses SSE frame.
func (e *Encoder) send(kind string, event wireEvent) {
	if e.err != nil {
		return
	}
	event.setMeta(kind, e.sequence)
	e.sequence++
	data, err := json.Marshal(event)
	if err != nil {
		e.err = err
		return
	}
	_, e.err = fmt.Fprintf(e.writer, "event: %s\ndata: %s\n\n", kind, data)
}

func makeResponse(id, model string, created int64, output []outputWire, status responseStatus, usage *ir.Usage) responseWire {
	r := responseWire{ID: id, Object: "response", Created: created, Model: model, Output: output, Status: status}
	if usage != nil {
		r.Usage = &responseUsage{Input: &usage.InputTokens, Output: &usage.OutputTokens, Total: usage.TotalTokens}
		if usage.CachedTokens != nil {
			r.Usage.InputDetails = &inputDetails{CachedTokens: usage.CachedTokens}
		}
		if usage.ReasoningTokens != nil {
			r.Usage.OutputDetails = &outputDetails{ReasoningTokens: usage.ReasoningTokens}
		}
	}
	return r
}

func terminalStatus(stop ir.StopReason) (responseStatus, *incompleteDetails) {
	switch stop {
	case ir.StopReasonLength:
		return responseIncomplete, &incompleteDetails{Reason: "max_output_tokens"}
	case ir.StopReasonContentFilter:
		return responseIncomplete, &incompleteDetails{Reason: "content_filter"}
	default:
		return responseCompleted, nil
	}
}

func (e *Encoder) response(status responseStatus, usage *ir.Usage) responseWire {
	output := make([]outputWire, 0, len(e.items))
	for _, it := range e.items {
		output = append(output, it.wire())
	}
	return makeResponse(e.id, e.model, e.created, output, status, usage)
}

// open emits output_item.added and the text or reasoning part.added event.
func (e *Encoder) open(kind itemKind, callID, name string) *outputItem {
	it := &outputItem{kind: kind, index: len(e.items), id: fmt.Sprintf("%s_item_%d", e.id, len(e.items)), callID: callID, name: name}
	e.items = append(e.items, it)
	e.send("response.output_item.added", &itemEvent{Index: it.index, Item: it.wire()})
	switch kind {
	case itemMessage:
		e.send("response.content_part.added", &partEvent{contentLocation: it.location(), Part: it.textPart()})
	case itemReasoning:
		e.send("response.reasoning_summary_part.added", &partEvent{contentLocation: it.location(), Part: it.summaryPart()})
	}
	return it
}

// appendText emits the delta event for the open text, reasoning or function item.
func (e *Encoder) appendText(it *outputItem, text string) {
	it.text.WriteString(text)
	kind := "response.function_call_arguments.delta"
	switch it.kind {
	case itemMessage:
		kind = "response.output_text.delta"
	case itemReasoning:
		kind = "response.reasoning_summary_text.delta"
	}
	e.send(kind, &deltaEvent{contentLocation: it.location(), Delta: text})
}

// close emits text/arguments.done, part.done when applicable, and output_item.done.
func (e *Encoder) close(it *outputItem) {
	if it == nil || it.closed {
		return
	}
	it.finish()
	loc := it.location()
	switch it.kind {
	case itemMessage:
		e.send("response.output_text.done", &textDoneEvent{contentLocation: loc, Text: it.text.String()})
		e.send("response.content_part.done", &partEvent{contentLocation: loc, Part: it.textPart()})
	case itemReasoning:
		e.send("response.reasoning_summary_text.done", &textDoneEvent{contentLocation: loc, Text: it.text.String()})
		e.send("response.reasoning_summary_part.done", &partEvent{contentLocation: loc, Part: it.summaryPart()})
	case itemFunction:
		e.send("response.function_call_arguments.done", &argumentsDoneEvent{contentLocation: loc, Arguments: it.text.String()})
	case itemCustom:
		e.send("response.custom_tool_call_input.delta", &deltaEvent{contentLocation: loc, Delta: it.customInput})
		e.send("response.custom_tool_call_input.done", &customDoneEvent{contentLocation: loc, Input: it.customInput})
	}
	e.send("response.output_item.done", &itemEvent{Index: it.index, Item: it.wire()})
}

// Encode emits response creation and content deltas; tools remain open for interleaved arguments.
func (e *Encoder) Encode(ev ir.Event) error {
	if !e.started {
		e.started = true
		e.send("response.created", &responseEvent{Response: e.response(responseInProgress, nil)})
		e.send("response.in_progress", &responseEvent{Response: e.response(responseInProgress, nil)})
	}
	e.collector.Add(ev)
	switch ev.Kind {
	case ir.EventTextDelta, ir.EventReasoningDelta:
		kind := itemMessage
		if ev.Kind == ir.EventReasoningDelta {
			kind = itemReasoning
		}
		if e.current == nil || e.current.kind != kind {
			e.close(e.current)
			e.current = e.open(kind, "", "")
		}
		e.appendText(e.current, ev.Text)
	case ir.EventToolCallStart:
		e.close(e.current)
		e.current = nil
		e.tools[ev.Index] = e.open(toolKind(ev.Name, e.custom), ev.CallID, ev.Name)
	case ir.EventToolArgsDelta:
		it := e.tools[ev.Index]
		if it == nil {
			return fmt.Errorf("tool index %d: arguments before start", ev.Index)
		}
		if it.kind == itemCustom {
			it.text.WriteString(ev.Text)
		} else {
			e.appendText(it, ev.Text)
		}
	case ir.EventError:
		return fmt.Errorf("upstream: %s", ev.Text)
	}
	return e.err
}

// Close emits remaining item.done events and the terminal response with trailing usage.
func (e *Encoder) Close() error {
	for _, it := range e.items {
		e.close(it)
	}
	result, err := e.collector.Result()
	if err != nil {
		return err
	}
	status, details := terminalStatus(result.Stop)
	r := e.response(status, result.Usage)
	r.Incomplete = details
	e.send("response."+string(status), &responseEvent{Response: r})
	return e.err
}

func toolKind(name string, custom map[string]bool) itemKind {
	if custom[name] {
		return itemCustom
	}
	return itemFunction
}

func EncodeResult(result ir.Result, requestID, model string, created int64, custom map[string]bool) ([]byte, error) {
	id := "resp_" + requestID
	output := make([]outputWire, 0, len(result.Parts))
	for i, p := range result.Parts {
		it := &outputItem{kind: itemMessage, id: fmt.Sprintf("%s_item_%d", id, i), callID: p.CallID, name: p.Name}
		switch p.Kind {
		case ir.PartText:
			it.text.WriteString(p.Text)
		case ir.PartReasoning:
			it.kind = itemReasoning
			it.text.WriteString(p.Text)
		case ir.PartToolCall:
			it.kind = toolKind(p.Name, custom)
			it.text.Write(p.Args)
		default:
			return nil, fmt.Errorf("result.parts[%d].kind: unsupported %q", i, p.Kind)
		}
		it.finish()
		output = append(output, it.wire())
	}
	status, details := terminalStatus(result.Stop)
	r := makeResponse(id, model, created, output, status, result.Usage)
	r.Incomplete = details
	return json.Marshal(r)
}
