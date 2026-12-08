package pricing

import (
	"math"
	"reflect"
	"testing"

	"github.com/tsukisic/capgate/internal/call"
)

func TestCost(t *testing.T) {
	rates := Rates{Currency: "CNY", InputPerMTok: 2_000_000, CachedInputPerMTok: new(int64(500_000)), OutputPerMTok: 8_000_000}
	usage := &call.Usage{PromptTokens: 12, CachedTokens: new(int64(3)), CompletionTokens: 4, ReasoningTokens: new(int64(2))}
	success := func(u *call.Usage) call.Attempt {
		return call.Attempt{Status: call.StatusSucceeded, Usage: u}
	}
	reported := success(usage)
	failed := call.Attempt{Status: call.StatusBrokenStream, Usage: usage}
	for _, tc := range []struct {
		name     string
		rates    Rates
		attempts []call.Attempt
		want     *int64
		wantErr  bool
	}{
		{"ordinary", rates, []call.Attempt{success(&call.Usage{PromptTokens: 12, CompletionTokens: 4})}, new(int64(56)), false},
		{"cached and reasoning", rates, []call.Attempt{reported}, new(int64(52)), false},
		{"cached exceeds input", rates, []call.Attempt{success(&call.Usage{PromptTokens: 1, CachedTokens: new(int64(3))})}, new(int64(2)), false},
		{"round once", Rates{Currency: "CNY", InputPerMTok: 1, CachedInputPerMTok: new(int64(1)), OutputPerMTok: 1}, []call.Attempt{reported}, new(int64(1)), false},
		{"missing cache rate", Rates{Currency: "CNY", InputPerMTok: 2_000_000, OutputPerMTok: 8_000_000}, []call.Attempt{reported}, new(int64(56)), false},
		{"free cached input", Rates{Currency: "CNY", InputPerMTok: 2_000_000, CachedInputPerMTok: new(int64(0))}, []call.Attempt{reported}, new(int64(18)), false},
		{"zero reported usage", rates, []call.Attempt{success(&call.Usage{})}, new(int64(0)), false},
		{"per call", Rates{Currency: "CNY", PerCall: 1000}, []call.Attempt{failed, success(nil)}, new(int64(1000)), false},
		{"per call failed", Rates{Currency: "CNY", PerCall: 1000}, []call.Attempt{failed}, nil, false},
		{"zero attempts", rates, nil, new(int64(0)), false},
		{"fallback success", rates, []call.Attempt{{Status: call.StatusUpstreamError, Usage: &call.Usage{PromptTokens: 100}}, reported}, new(int64(52)), false},
		{"broken stream", rates, []call.Attempt{failed}, nil, false},
		{"missing usage", rates, []call.Attempt{success(nil)}, nil, false},
		{"unpriced", Rates{}, []call.Attempt{reported}, nil, false},
		{"negative tokens", rates, []call.Attempt{success(&call.Usage{PromptTokens: -1})}, nil, true},
		{"negative reasoning tokens", rates, []call.Attempt{success(&call.Usage{PromptTokens: 1, ReasoningTokens: new(int64(-1))})}, nil, true},
		{"128 bit numerator", Rates{Currency: "CNY", InputPerMTok: 1_000_000}, []call.Attempt{success(&call.Usage{PromptTokens: MaxSafeAmount})}, new(int64(MaxSafeAmount)), false},
		{"rounding over the bound", Rates{Currency: "CNY", InputPerMTok: 1_000_000, OutputPerMTok: 1}, []call.Attempt{success(&call.Usage{PromptTokens: MaxSafeAmount, CompletionTokens: 1})}, nil, true},
		{"oversized output", Rates{Currency: "CNY", InputPerMTok: MaxSafeAmount, OutputPerMTok: MaxSafeAmount}, []call.Attempt{success(&call.Usage{PromptTokens: math.MaxInt64, CompletionTokens: math.MaxInt64})}, nil, true},
		{"oversized per call", Rates{Currency: "CNY", PerCall: MaxSafeAmount + 1}, []call.Attempt{success(nil)}, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cost, err := NewSnapshot(tc.rates).Cost(call.Outcome{Attempts: tc.attempts})
			if (err != nil) != tc.wantErr {
				t.Fatalf("cost error: %v, want error=%t", err, tc.wantErr)
			}
			if !reflect.DeepEqual(cost, tc.want) {
				t.Fatalf("cost=%+v, want %+v", cost, tc.want)
			}
		})
	}
}

func TestSnapshotCopiesRates(t *testing.T) {
	rates := Rates{Currency: "CNY", CachedInputPerMTok: new(int64(million * 2))}
	price := NewSnapshot(rates)
	*rates.CachedInputPerMTok = 0
	rates.Currency = ""
	cost, err := price.Cost(call.Outcome{Attempts: []call.Attempt{{
		Status: call.StatusSucceeded, Usage: &call.Usage{PromptTokens: 2, CachedTokens: new(int64(2))},
	}}})
	if err != nil || cost == nil || *cost != 4 {
		t.Fatalf("snapshot cost=%v, error=%v", cost, err)
	}
}

func TestEstimateReserve(t *testing.T) {
	tokenRates := NewSnapshot(Rates{
		Currency:      "CNY",
		InputPerMTok:  2_000_000,
		OutputPerMTok: 8_000_000,
	})
	perCallRates := NewSnapshot(Rates{Currency: "CNY", PerCall: 1000})
	unpriced := NewSnapshot(Rates{})

	if unpriced.IsPriced() || unpriced.IsPerCall() {
		t.Fatal("unpriced snapshot flags")
	}
	if !tokenRates.IsPriced() || tokenRates.IsPerCall() {
		t.Fatal("token snapshot flags")
	}
	if !perCallRates.IsPriced() || !perCallRates.IsPerCall() {
		t.Fatal("per-call snapshot flags")
	}

	for _, tc := range []struct {
		name    string
		snap    Snapshot
		in, out int64
		want    int64
		wantErr bool
	}{
		{"unpriced", unpriced, 100, 4096, 0, false},
		{"per call", perCallRates, 500, 0, 1000, false},
		{"token exact", tokenRates, 10, 4, 52, false},
		{"token ceil once", NewSnapshot(Rates{Currency: "CNY", InputPerMTok: 1, OutputPerMTok: 1}), 1, 1, 1, false},
		{"negative input", tokenRates, -1, 10, 0, true},
		{"negative output", tokenRates, 10, -1, 0, true},
		{"max safe boundary", NewSnapshot(Rates{Currency: "CNY", InputPerMTok: 1_000_000}), MaxSafeAmount, 0, MaxSafeAmount, false},
		{"overflow max safe", NewSnapshot(Rates{Currency: "CNY", InputPerMTok: 1_000_000, OutputPerMTok: 1}), MaxSafeAmount, 1, 0, true},
		{"oversized per call", NewSnapshot(Rates{Currency: "CNY", PerCall: MaxSafeAmount + 1}), 0, 0, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.snap.EstimateReserve(tc.in, tc.out)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err=%v wantErr=%t", err, tc.wantErr)
			}
			if got != tc.want {
				t.Fatalf("got=%d want=%d", got, tc.want)
			}
		})
	}
}
