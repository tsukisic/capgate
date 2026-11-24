// Package pricing computes per-request charges in integer micro-units.
package pricing

import (
	"errors"
	"math/bits"

	"github.com/tsukisic/gateway/internal/call"
)

const (
	million       = 1_000_000
	MaxSafeAmount = 1<<53 - 1 // Redis Lua uses IEEE-754 doubles.
)

type Rates struct {
	Currency           string
	InputPerMTok       int64
	CachedInputPerMTok *int64
	OutputPerMTok      int64
	PerCall            int64
}

// Snapshot holds validated rates by value, independent of the source config.
type Snapshot struct {
	currency           string
	inputPerMTok       int64
	cachedInputPerMTok int64
	outputPerMTok      int64
	perCall            int64
}

func NewSnapshot(rates Rates) Snapshot {
	cached := rates.InputPerMTok
	if rates.CachedInputPerMTok != nil {
		cached = *rates.CachedInputPerMTok
	}
	return Snapshot{
		currency: rates.Currency, inputPerMTok: rates.InputPerMTok,
		cachedInputPerMTok: cached, outputPerMTok: rates.OutputPerMTok, perCall: rates.PerCall,
	}
}

// Cost charges the final successful attempt. A nil cost means the capability
// is unpriced or an attempted request lacks a calculable charge.
func (s Snapshot) Cost(out call.Outcome) (*int64, error) {
	if len(out.Attempts) == 0 {
		return new(int64(0)), nil
	}
	attempt := out.Attempts[len(out.Attempts)-1]
	if s.currency == "" || attempt.Status != call.StatusSucceeded {
		return nil, nil
	}
	if s.perCall > MaxSafeAmount {
		return nil, errors.New("charge exceeds safe amount")
	}
	if s.perCall > 0 {
		return new(s.perCall), nil
	}
	if attempt.Usage == nil {
		return nil, nil
	}
	u := attempt.Usage
	var cached int64
	if u.CachedTokens != nil {
		cached = *u.CachedTokens
	}
	if u.PromptTokens < 0 || cached < 0 || u.CompletionTokens < 0 || (u.ReasoningTokens != nil && *u.ReasoningTokens < 0) {
		return nil, errors.New("negative token count")
	}
	input := max(u.PromptTokens-cached, 0)

	// Three products of non-negative int64 values fit in uint128. Sum them
	// before rounding once, so every positive fractional micro-unit rounds up.
	var hi, lo uint64
	for _, term := range [...]struct{ count, rate int64 }{
		{input, s.inputPerMTok},
		{cached, s.cachedInputPerMTok},
		{u.CompletionTokens, s.outputPerMTok},
	} {
		productHi, productLo := bits.Mul64(uint64(term.count), uint64(term.rate))
		var carry uint64
		lo, carry = bits.Add64(lo, productLo, 0)
		hi += productHi + carry
	}
	if hi >= million {
		return nil, errors.New("charge exceeds safe amount")
	}
	cost, remainder := bits.Div64(hi, lo, million)
	if cost > MaxSafeAmount || cost == MaxSafeAmount && remainder != 0 {
		return nil, errors.New("charge exceeds safe amount")
	}
	if remainder != 0 {
		cost++
	}
	return new(int64(cost)), nil
}
