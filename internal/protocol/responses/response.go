package responses

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/tsukisic/capgate/internal/protocol/ir"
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

const (
	eventResponseCreated         = "response.created"
	eventResponseInProgress      = "response.in_progress"
	eventResponseCompleted       = "response.completed"
	eventResponseIncomplete      = "response.incomplete"
	eventResponseFailed          = "response.failed"
	eventOutputItemAdded         = "response.output_item.added"
	eventOutputItemDone          = "response.output_item.done"
	eventContentPartAdded        = "response.content_part.added"
	eventContentPartDone         = "response.content_part.done"
	eventOutputTextDelta         = "response.output_text.delta"
	eventOutputTextDone          = "response.output_text.done"
	eventReasoningPartAdded      = "response.reasoning_summary_part.added"
	eventReasoningPartDone       = "response.reasoning_summary_part.done"
	eventReasoningSummaryDelta   = "response.reasoning_summary_text.delta"
	eventReasoningSummaryDone    = "response.reasoning_summary_text.done"
	eventReasoningTextDelta      = "response.reasoning_text.delta"
	eventFunctionArgsDelta       = "response.function_call_arguments.delta"
	eventFunctionArgsDone        = "response.function_call_arguments.done"
	eventCustomToolInputDelta    = "response.custom_tool_call_input.delta"
	eventCustomToolInputDone     = "response.custom_tool_call_input.done"
)

type itemEvents struct {
	partAdded string
	delta     string
	done      string
	partDone  string
}

var itemEventTable = map[itemKind]itemEvents{
	itemMessage: {
		partAdded: eventContentPartAdded,
		delta:     eventOutputTextDelta,
		done:      eventOutputTextDone,
		partDone:  eventContentPartDone,
	},
	itemReasoning: {
		partAdded: eventReasoningPartAdded,
		delta:     eventReasoningSummaryDelta,
		done:      eventReasoningSummaryDone,
		partDone:  eventReasoningPartDone,
	},
	itemFunction: {
		delta: eventFunctionArgsDelta,
		done:  eventFunctionArgsDone,
	},
	itemCustom: {
		delta: eventCustomToolInputDelta,
		done:  eventCustomToolInputDone,
	},
}

type itemState uint8

const (
	itemOpen itemState = iota
	itemCompleted
	itemIncomplete
)

func (s itemState) wireStatus() responseStatus {
	switch s {
	case itemCompleted:
		return responseCompleted
	case itemIncomplete:
		return responseIncomplete
	default:
		return responseInProgress
	}
}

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
	kind        itemKind
	id          string
	index       int
	callID      string
	name        string
	text        strings.Builder
	state       itemState
	customInput string
}

func (it *outputItem) wire() outputWire {
	base := itemBase{ID: it.id, Type: it.kind, Status: it.state.wireStatus()}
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

func (it *outputItem) part() partWire {
	if it.kind == itemReasoning {
		return it.summaryPart()
	}
	return it.textPart()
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
		if input, ok := decodeCustomInput(it.text.String()); ok {
			it.customInput = input
			it.state = itemCompleted
		} else {
			it.state = itemIncomplete
		}
		return
	}
	it.state = itemCompleted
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
	e.send(eventOutputItemAdded, &itemEvent{Index: it.index, Item: it.wire()})
	if evs := itemEventTable[kind]; evs.partAdded != "" {
		e.send(evs.partAdded, &partEvent{contentLocation: it.location(), Part: it.part()})
	}
	return it
}

// appendText emits the delta event for the open text, reasoning or function item.
func (e *Encoder) appendText(it *outputItem, text string) {
	it.text.WriteString(text)
	e.send(itemEventTable[it.kind].delta, &deltaEvent{contentLocation: it.location(), Delta: text})
}

// close emits text/arguments.done, part.done when applicable, and output_item.done.
func (e *Encoder) close(it *outputItem) {
	if it == nil || it.state != itemOpen {
		return
	}
	it.finish()
	loc := it.location()
	evs := itemEventTable[it.kind]
	switch it.kind {
	case itemMessage, itemReasoning:
		e.send(evs.done, &textDoneEvent{contentLocation: loc, Text: it.text.String()})
		e.send(evs.partDone, &partEvent{contentLocation: loc, Part: it.part()})
	case itemFunction:
		e.send(evs.done, &argumentsDoneEvent{contentLocation: loc, Arguments: it.text.String()})
	case itemCustom:
		e.send(evs.delta, &deltaEvent{contentLocation: loc, Delta: it.customInput})
		e.send(evs.done, &customDoneEvent{contentLocation: loc, Input: it.customInput})
	}
	e.send(eventOutputItemDone, &itemEvent{Index: it.index, Item: it.wire()})
}

// Encode emits response creation and content deltas; tools remain open for interleaved arguments.
func (e *Encoder) Encode(ev ir.Event) error {
	if !e.started {
		e.started = true
		e.send(eventResponseCreated, &responseEvent{Response: e.response(responseInProgress, nil)})
		e.send(eventResponseInProgress, &responseEvent{Response: e.response(responseInProgress, nil)})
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
