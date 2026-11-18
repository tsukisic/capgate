package protocol

// StreamErrorCode identifies failures after client output has started.
type StreamErrorCode string

const (
	StreamErrorBroken   StreamErrorCode = "upstream_stream_broken"
	StreamErrorTimeout  StreamErrorCode = "upstream_timeout"
	StreamErrorUpstream StreamErrorCode = "upstream_error"
	StreamErrorShutdown StreamErrorCode = "gateway_shutdown"
)

type StreamFailureWriter interface {
	WriteFailure(StreamErrorCode, string) error
}
