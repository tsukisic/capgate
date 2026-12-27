package proxy

import (
	"context"
	"encoding/json/v2"
	"io"
	"math"
	"net/http"
	"time"

	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/route"
)

// RerankLimits are the response bounds derived from the client request.
type RerankLimits struct {
	Documents  int
	MaxResults int
}

func (p *Proxy) forwardRerank(w http.ResponseWriter, r *http.Request, candidate route.Candidate, body []byte, limits RerankLimits) call.Outcome {
	return p.attemptUpstream(r, candidate, body, false, func(resp *http.Response, reader io.Reader, _ context.CancelCauseFunc, _ *firstOutputTimer, attempt *call.Attempt) call.Status {
		writeUpstreamHeaders(w, resp)
		return p.copyBody(w, reader, resp.StatusCode, attempt, limits.observe)
	})
}

func (limits RerankLimits) observe(body []byte, attempt *call.Attempt) bool {
	var response struct {
		Results []struct {
			Index *int     `json:"index"`
			Score *float64 `json:"relevance_score"`
		} `json:"results"`
		Usage struct {
			PromptTokens *int64 `json:"prompt_tokens"`
			TotalTokens  int64  `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		return false
	}
	if len(response.Results) == 0 || len(response.Results) > min(limits.Documents, limits.MaxResults) {
		return false
	}
	seen := make(map[int]bool, len(response.Results))
	for _, result := range response.Results {
		if result.Index == nil || *result.Index < 0 || *result.Index >= limits.Documents || seen[*result.Index] {
			return false
		}
		if result.Score == nil || math.IsNaN(*result.Score) || math.IsInf(*result.Score, 0) {
			return false
		}
		seen[*result.Index] = true
	}
	attempt.FirstOutputAt = new(time.Now())
	if tokens := response.Usage.PromptTokens; tokens != nil {
		attempt.Usage = &call.Usage{PromptTokens: *tokens, TotalTokens: response.Usage.TotalTokens}
	}
	return true
}
