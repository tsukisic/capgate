package proxy

import (
	"encoding/json"
	"time"

	"github.com/tsukisic/gateway/internal/call"
)

func rewriteEmbedding(body []byte, model string) ([]byte, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return nil, err
	}
	fields["model"], _ = json.Marshal(model)
	return json.Marshal(fields)
}

func observeEmbedding(body []byte, attempt *call.Attempt) bool {
	var response struct {
		// Decode the list shape and leave vectors in the passthrough body.
		Data  []struct{} `json:"data"`
		Usage struct {
			PromptTokens *int64 `json:"prompt_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(body, &response); err != nil || len(response.Data) == 0 {
		return false
	}
	attempt.FirstOutputAt = new(time.Now())
	if tokens := response.Usage.PromptTokens; tokens != nil {
		attempt.Usage = &call.Usage{PromptTokens: *tokens}
	}
	return true
}
