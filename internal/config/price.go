package config

import (
	"fmt"
	"reflect"

	"github.com/tsukisic/capgate/internal/pricing"
	"golang.org/x/text/currency"
)

type PriceConfig struct {
	Currency           string `mapstructure:"currency"`
	InputPerMTok       *int64 `mapstructure:"input_per_mtok"`
	CachedInputPerMTok *int64 `mapstructure:"cached_input_per_mtok"`
	OutputPerMTok      *int64 `mapstructure:"output_per_mtok"`
	PerCall            *int64 `mapstructure:"per_call"`
}

// decodePriceInput stops Viper's weak decoding from truncating or coercing
// monetary scalars before their range is validated.
func decodePriceInput(from, to reflect.Type, data any) (any, error) {
	if to != reflect.TypeFor[PriceConfig]() || from.Kind() != reflect.Map {
		return data, nil
	}
	fields, ok := data.(map[string]any)
	if !ok {
		return data, nil
	}
	for _, name := range []string{"input_per_mtok", "cached_input_per_mtok", "output_per_mtok", "per_call"} {
		value, present := fields[name]
		if !present {
			continue
		}
		switch value.(type) {
		case int, int64:
		default:
			return nil, fmt.Errorf("%s: expected an int64 integer", name)
		}
	}
	return data, nil
}

func (p *PriceConfig) validate() error {
	unit, err := currency.ParseISO(p.Currency)
	if err != nil || unit.String() != p.Currency || p.Currency == "XXX" {
		return fmt.Errorf("currency: expected an uppercase ISO 4217 currency code")
	}
	for _, field := range []struct {
		name string
		rate *int64
	}{
		{"input_per_mtok", p.InputPerMTok},
		{"cached_input_per_mtok", p.CachedInputPerMTok},
		{"output_per_mtok", p.OutputPerMTok},
		{"per_call", p.PerCall},
	} {
		if field.rate != nil && (*field.rate < 0 || *field.rate > pricing.MaxSafeAmount) {
			return fmt.Errorf("%s: must be 0..%d", field.name, pricing.MaxSafeAmount)
		}
	}
	hasTokenRate := p.InputPerMTok != nil || p.CachedInputPerMTok != nil || p.OutputPerMTok != nil
	if p.PerCall != nil {
		if *p.PerCall == 0 || hasTokenRate {
			return fmt.Errorf("per_call: must be positive and used without token rates")
		}
	} else if !hasTokenRate {
		return fmt.Errorf("expected at least one token rate or per_call")
	}
	return nil
}

func (p *PriceConfig) Snapshot() pricing.Snapshot {
	if p == nil {
		return pricing.Snapshot{}
	}
	rates := pricing.Rates{Currency: p.Currency, CachedInputPerMTok: p.CachedInputPerMTok}
	if p.InputPerMTok != nil {
		rates.InputPerMTok = *p.InputPerMTok
	}
	if p.OutputPerMTok != nil {
		rates.OutputPerMTok = *p.OutputPerMTok
	}
	if p.PerCall != nil {
		rates.PerCall = *p.PerCall
	}
	return pricing.NewSnapshot(rates)
}
