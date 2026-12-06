// Package healthprobe provides a standalone HTTP healthcheck probe helper with
// no internal business dependencies so gateway, worker, and benchstub can share it.
package healthprobe

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"time"
)

// Probe issues a GET request to rawURL with a 2s client timeout and returns nil
// only when the server responds with HTTP 200 OK.
func Probe(ctx context.Context, rawURL string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("healthcheck returned status %d", resp.StatusCode)
	}
	return nil
}
