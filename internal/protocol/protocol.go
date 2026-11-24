// Package protocol identifies supported wire protocols across configuration and calls.
package protocol

type Protocol string

const (
	ProtocolChat      Protocol = "chat"
	ProtocolResponses Protocol = "responses"
	ProtocolEmbedding Protocol = "embedding"
	ProtocolRerank    Protocol = "rerank"
	ProtocolMCP       Protocol = "mcp"
)
