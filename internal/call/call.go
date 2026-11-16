// Package call defines the result contract shared by proxy and accounting.
package call

import "time"

type Call struct {
	ID         string
	Capability string
	Stream     bool
	StartedAt  time.Time
}

type Usage struct {
	PromptTokens     int64 `json:"prompt_tokens"`
	CompletionTokens int64 `json:"completion_tokens"`
	TotalTokens      int64 `json:"total_tokens"`
}

type Attempt struct {
	Upstream    string
	Model       string
	Protocol    string
	StartedAt   time.Time
	EndedAt     time.Time
	FirstByteAt *time.Time
	HTTPStatus  int
	Status      string
	Usage       *Usage
}

type Outcome struct {
	Status      string
	Usage       *Usage
	FirstByteAt *time.Time
	EndedAt     time.Time
	Attempts    []Attempt
}
