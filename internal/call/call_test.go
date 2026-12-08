package call

import (
	"testing"
	"time"
)

func TestTerminal(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		a      Attempt
		status RequestStatus
		result AttemptOutcome
	}{
		{Attempt{Status: StatusSucceeded}, "ok", "ok"},
		{Attempt{Status: StatusClientCanceled, FirstOutputAt: &now}, "client_canceled", "canceled"},
		{Attempt{Status: StatusBrokenStream, FirstByteAt: &now, HTTPStatus: 200}, "upstream_failed", "retryable_error"},
		{Attempt{Status: StatusBrokenStream, FirstOutputAt: &now, HTTPStatus: 200}, "broken_after_output", "broken_after_output"},
		{Attempt{Status: StatusRequestTimeout}, "upstream_failed", "timeout"},
		{Attempt{Status: StatusRequestTimeout, FirstOutputAt: &now, HTTPStatus: 200}, "broken_after_output", "broken_after_output"},
		{Attempt{Status: StatusUpstreamIdleTimeout}, "upstream_failed", "retryable_error"},
		{Attempt{Status: StatusUpstreamFirstOutputTimeout}, "upstream_failed", "retryable_error"},
		{Attempt{Status: StatusUpstreamError, HTTPStatus: 401}, "upstream_failed", "retryable_error"},
		{Attempt{Status: StatusUpstreamError, HTTPStatus: 403}, "upstream_failed", "retryable_error"},
		{Attempt{Status: StatusUpstreamError, HTTPStatus: 408}, "upstream_failed", "retryable_error"},
		{Attempt{Status: StatusRequestTimeout, HTTPStatus: 408}, "upstream_failed", "timeout"},
		{Attempt{Status: StatusUpstreamError, HTTPStatus: 401, FirstOutputAt: &now}, "upstream_failed", "fatal_error"},
		{Attempt{Status: StatusUpstreamError, HTTPStatus: 400}, "upstream_failed", "fatal_error"},
		{Attempt{Status: StatusUpstreamKeyMissing}, "upstream_failed", "retryable_error"},
		{Attempt{Status: StatusUpstreamError, HTTPStatus: 503}, "upstream_failed", "retryable_error"},
	} {
		s, r, _ := tc.a.Terminal()
		if s != tc.status || r != tc.result {
			t.Fatalf("%+v => %s %s", tc.a, s, r)
		}
	}
}

func TestRetryableClassification(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name string
		a    Attempt
		want bool
	}{
		{"401 before output", Attempt{Status: StatusUpstreamError, HTTPStatus: 401}, true},
		{"403 before output", Attempt{Status: StatusUpstreamError, HTTPStatus: 403}, true},
		{"408 before output", Attempt{Status: StatusUpstreamError, HTTPStatus: 408}, true},
		{"429 before output", Attempt{Status: StatusUpstreamError, HTTPStatus: 429}, true},
		{"500 before output", Attempt{Status: StatusUpstreamError, HTTPStatus: 500}, true},
		{"400 non-retryable", Attempt{Status: StatusUpstreamError, HTTPStatus: 400}, false},
		{"404 non-retryable", Attempt{Status: StatusUpstreamError, HTTPStatus: 404}, false},
		{"first output timeout", Attempt{Status: StatusUpstreamFirstOutputTimeout}, true},
		{"overall request deadline non-retryable", Attempt{Status: StatusRequestTimeout}, false},
		{"overall deadline with 408 non-retryable", Attempt{Status: StatusRequestTimeout, HTTPStatus: 408}, false},
		{"client canceled non-retryable", Attempt{Status: StatusClientCanceled}, false},
		{"post-output 401 non-retryable", Attempt{Status: StatusUpstreamError, HTTPStatus: 401, FirstOutputAt: &now}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.a.Retryable(); got != tc.want {
				t.Fatalf("Retryable() = %v, want %v for %+v", got, tc.want, tc.a)
			}
		})
	}
}
