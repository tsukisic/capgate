package proxy

import (
	"os"
	"testing"
)

func TestMain(m *testing.M) {
	// Pre-populate constant test API key env vars once so test functions can
	// safely call t.Parallel() without repeating t.Setenv on every case.
	for k, v := range map[string]string{
		"TEST_FALLBACK_KEY":  "fixture",
		"TEST_HARDENING_KEY": "fixture",
		"TEST_UPSTREAM_KEY":  "test-key",
		"TEST_RESPONSES_KEY": "replay",
	} {
		_ = os.Setenv(k, v)
	}
	os.Exit(m.Run())
}
