package responses

import (
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/protocol/ir"
	"github.com/tsukisic/capgate/internal/protocol/sse"
)

type errorDetail struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Code    string `json:"code"`
}

// Output owns Responses client encoding, including non-streaming collection.
type Output struct {
	protocol.StreamOutput
	writer  http.ResponseWriter
	encoder *Encoder
}

func NewOutput(w http.ResponseWriter, stream bool, requestID, model string, created int64, custom map[string]bool) *Output {
	enc := NewEncoder(w, requestID, model, created, custom)
	return &Output{
		StreamOutput: protocol.NewStreamOutput(w, stream, enc, func(result ir.Result) ([]byte, error) {
			return EncodeResult(result, requestID, model, created, custom)
		}),
		writer:  w,
		encoder: enc,
	}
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
	o.encoder.send(eventResponseFailed, &responseEvent{Response: response})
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
