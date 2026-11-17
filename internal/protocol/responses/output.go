package responses

import (
	"encoding/json"
	"net/http"

	"github.com/tsukisic/gateway/internal/protocol/ir"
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
	// committed is true once response bytes or headers have been sent to the client.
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

func (o *Output) WriteError(status int, code, message string) {
	o.committed = true
	WriteError(o.writer, status, code, message)
}

func (o *Output) Fail(code, message string) {
	if o.committed {
		return
	}
	o.WriteError(http.StatusBadGateway, code, message)
}
