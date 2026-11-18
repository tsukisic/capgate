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
		{Attempt{Status: StatusUpstreamError, HTTPStatus: 401, FirstOutputAt: &now}, "upstream_failed", "fatal_error"},
		{Attempt{Status: StatusUpstreamKeyMissing}, "upstream_failed", "retryable_error"},
		{Attempt{Status: StatusUpstreamError, HTTPStatus: 503}, "upstream_failed", "retryable_error"},
	} {
		s, r, _ := tc.a.Terminal()
		if s != tc.status || r != tc.result {
			t.Fatalf("%+v => %s %s", tc.a, s, r)
		}
	}
}
