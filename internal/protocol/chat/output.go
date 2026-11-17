package chat

import (
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/tsukisic/gateway/internal/protocol"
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

// Output owns Chat client encoding, including non-streaming collection.
type Output struct {
	writer    http.ResponseWriter
	stream    bool
	requestID string
	model     string
	created   int64
	encoder   *Encoder
	collector ir.Collector
	// committed is true once encoding has started; the proxy owns client delivery.
	committed bool
}

func NewOutput(w http.ResponseWriter, stream bool, requestID, model string, created int64) *Output {
	return &Output{writer: w, stream: stream, requestID: requestID, model: model, created: created, encoder: NewEncoder(w, requestID, model, created)}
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
	data, err := EncodeResult(result, o.requestID, o.model, o.created)
	if err != nil {
		return err
	}
	o.writer.Header().Set("Content-Type", "application/json")
	o.committed = true
	_, err = o.writer.Write(data)
	return err
}

// WriteFailure appends a terminal error without a successful DONE marker.
func (o *Output) WriteFailure(code protocol.StreamErrorCode, message string) error {
	return NewFailureWriter(o.writer).WriteFailure(code, message)
}

type FailureWriter struct{ writer http.ResponseWriter }

func NewFailureWriter(w http.ResponseWriter) *FailureWriter { return &FailureWriter{writer: w} }

func (o *FailureWriter) WriteFailure(code protocol.StreamErrorCode, message string) error {
	data, err := json.Marshal(errorResponse{Error: errorDetail{Message: message, Type: "gateway_error", Code: string(code)}})
	if err != nil {
		return fmt.Errorf("chat error frame: %w", err)
	}
	// End a possibly unfinished upstream frame; extra blank lines are harmless in SSE.
	if _, err := fmt.Fprintf(o.writer, "\n\ndata: %s\n\n", data); err != nil {
		return fmt.Errorf("chat error frame: %w", err)
	}
	return http.NewResponseController(o.writer).Flush()
}
