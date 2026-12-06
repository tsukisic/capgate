package proxy

import (
	"encoding/json"
	"time"

	"github.com/tsukisic/capgate/internal/call"
)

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
