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

// Output owns Chat client encoding, including non-streaming collection.
type Output struct {
	protocol.StreamOutput
	writer http.ResponseWriter
}

func NewOutput(w http.ResponseWriter, stream bool, requestID, model string, created int64) *Output {
	return &Output{
		StreamOutput: protocol.NewStreamOutput(w, stream, NewEncoder(w, requestID, model, created), func(result ir.Result) ([]byte, error) {
			return EncodeResult(result, requestID, model, created)
		}),
		writer: w,
	}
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
