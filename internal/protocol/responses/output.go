package responses

import (
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/tsukisic/gateway/internal/protocol"
	"github.com/tsukisic/gateway/internal/protocol/ir"
	"github.com/tsukisic/gateway/internal/protocol/sse"
)

type errorDetail struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Code    string `json:"code"`
}

type errorResponse struct {
	Error errorDetail `json:"error"`
}

func WriteError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(errorResponse{Error: errorDetail{Message: message, Type: "gateway_error", Code: code}})
}

// Output owns Responses client encoding, including non-streaming collection.
type Output struct {
	writer    http.ResponseWriter
	stream    bool
	requestID string
	model     string
	created   int64
	custom    map[string]bool
	encoder   *Encoder
	collector ir.Collector
	// committed is true once encoding has started; the proxy owns client delivery.
	committed bool
}

func NewOutput(w http.ResponseWriter, stream bool, requestID, model string, created int64, custom map[string]bool) *Output {
	return &Output{writer: w, stream: stream, requestID: requestID, model: model, created: created, custom: custom, encoder: NewEncoder(w, requestID, model, created, custom)}
}

func (o *Output) Consume(ev ir.Event) error {
	if !o.stream {
		o.collector.Add(ev)
		return nil
	}
	if !o.committed {
		o.writer.Header().Set("Content-Type", "text/event-stream")
		o.committed = true
	}
	if err := o.encoder.Encode(ev); err != nil {
		return err
	}
	return http.NewResponseController(o.writer).Flush()
}

func (o *Output) Close() error {
	if o.stream {
		if err := o.encoder.Close(); err != nil {
			return err
		}
		return http.NewResponseController(o.writer).Flush()
	}
	result, err := o.collector.Result()
	if err != nil {
		return err
	}
	data, err := EncodeResult(result, o.requestID, o.model, o.created, o.custom)
	if err != nil {
		return err
	}
	o.writer.Header().Set("Content-Type", "application/json")
	o.committed = true
	_, err = o.writer.Write(data)
	return err
}

func (o *Output) WriteFailure(code protocol.StreamErrorCode, message string) error {
	return (&FailureWriter{writer: o.writer, encoder: o.encoder}).WriteFailure(code, message)
}

// FailureWriter tracks passthrough metadata and writes only a failure frame.
type FailureWriter struct {
	writer  http.ResponseWriter
	encoder *Encoder
}

func NewFailureWriter(w http.ResponseWriter, requestID, model string, created int64) *FailureWriter {
	return &FailureWriter{writer: w, encoder: &Encoder{writer: w, id: "resp_" + requestID, model: model, created: created}}
}

func (o *FailureWriter) WriteFailure(code protocol.StreamErrorCode, message string) error {
	// End a possibly unfinished upstream frame; extra blank lines are harmless in SSE.
	if _, err := o.writer.Write([]byte("\n\n")); err != nil {
		return fmt.Errorf("responses error separator: %w", err)
	}
	response := o.encoder.response(responseFailed, nil)
	response.Error = &errorDetail{Code: string(code), Message: message, Type: "gateway_error"}
	o.encoder.send("response.failed", &responseEvent{Response: response})
	if o.encoder.err != nil {
		return fmt.Errorf("responses error frame: %w", o.encoder.err)
	}
	return http.NewResponseController(o.writer).Flush()
}

// ObserveFrame tracks only the identity and sequence needed after passthrough.
func (o *FailureWriter) ObserveFrame(frame sse.Frame) {
	var event struct {
		Sequence *int `json:"sequence_number"`
		Response struct {
			ID string `json:"id"`
		} `json:"response"`
	}
	if json.Unmarshal(frame.Data, &event) != nil {
		return
	}
	if event.Sequence != nil {
		o.encoder.sequence = *event.Sequence + 1
	}
	if event.Response.ID != "" {
		o.encoder.id = event.Response.ID
	}
}
