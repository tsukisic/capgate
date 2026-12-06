// Package pricing computes per-request charges in integer micro-units.
package pricing

import (
	"errors"
	"math/bits"

	"github.com/tsukisic/capgate/internal/call"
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

// IsPriced reports whether the capability has configured pricing rates.
func (s Snapshot) IsPriced() bool { return s.currency != "" }

// IsPerCall reports whether the capability uses flat per-call pricing.
func (s Snapshot) IsPerCall() bool { return s.currency != "" && s.perCall > 0 }

// EstimateReserve calculates the pre-request balance reservation in micro-units.
// Unpriced capabilities return 0; per-call capabilities return perCall; token-priced
// capabilities multiply inputTokens and outputTokens by their rates and round up.
func (s Snapshot) EstimateReserve(inputTokens, outputTokens int64) (int64, error) {
	if s.currency == "" {
		return 0, nil
	}
	if s.perCall > MaxSafeAmount {
		return 0, errors.New("charge exceeds safe amount")
	}
	if s.perCall > 0 {
		return s.perCall, nil
	}
	if inputTokens < 0 || outputTokens < 0 {
		return 0, errors.New("negative token count")
	}
	return computeTokenCost(
		tokenTerm{inputTokens, s.inputPerMTok},
		tokenTerm{outputTokens, s.outputPerMTok},
	)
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
	cost, err := computeTokenCost(
		tokenTerm{input, s.inputPerMTok},
		tokenTerm{cached, s.cachedInputPerMTok},
		tokenTerm{u.CompletionTokens, s.outputPerMTok},
	)
	if err != nil {
		return nil, err
	}
	return new(cost), nil
}

type tokenTerm struct {
	count int64
	rate  int64
}

// computeTokenCost sums non-negative uint128 products and divides by 1,000,000,
// rounding any positive fractional micro-unit up while enforcing MaxSafeAmount.
func computeTokenCost(terms ...tokenTerm) (int64, error) {
	var hi, lo uint64
	for _, term := range terms {
		productHi, productLo := bits.Mul64(uint64(term.count), uint64(term.rate))
		var carry uint64
		lo, carry = bits.Add64(lo, productLo, 0)
		hi += productHi + carry
	}
	if hi >= million {
		return 0, errors.New("charge exceeds safe amount")
	}
	cost, remainder := bits.Div64(hi, lo, million)
	if cost > MaxSafeAmount || cost == MaxSafeAmount && remainder != 0 {
		return 0, errors.New("charge exceeds safe amount")
	}
	if remainder != 0 {
		cost++
	}
	return int64(cost), nil
}
