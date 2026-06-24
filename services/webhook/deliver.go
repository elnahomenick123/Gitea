package webhook

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"time"

	"code.gitea.io/gitea/models"
	"code.gitea.io/gitea/modules/setting"
	"code.gitea.io/gitea/modules/log"
)

// deliverWebhook sends a single webhook request and handles retries/back‑off.
// It is called by the worker pool in a separate goroutine.
func deliverWebhook(ctx context.Context, hook *models.Webhook, payload []byte) error {
	// Build the HTTP request.
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, hook.URL, io.NopCloser(bytes.NewReader(payload)))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	// Add any custom headers defined on the webhook.
	for k, v := range hook.HTTPHeaders {
		req.Header.Set(k, v)
	}

	// Ensure the HTTP client respects the global webhook timeout.
	client := &http.Client{
		Timeout: time.Duration(setting.Webhook.Timeout) * time.Second,
	}

	// Perform the request.
	resp, err := client.Do(req)
	if err != nil {
		// Network error – treat as a temporary failure.
		return err
	}
	defer resp.Body.Close()

	// Read the response body (discarded, but needed to reuse connections).
	_, _ = io.Copy(io.Discard, resp.Body)

	// Successful delivery.
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}

	// Handle rate‑limit (429) specially.
	if resp.StatusCode == http.StatusTooManyRequests {
		backoff := parseRetryAfter(resp.Header.Get("Retry-After"))
		if backoff <= 0 {
			// Fallback to a sensible default back‑off.
			backoff = 5 * time.Second
		}
		log.Warn("Webhook %s hit rate limit, backing off for %s", hook.URL, backoff)

		// Wait for the back‑off period or context cancellation.
		select {
		case <-time.After(backoff):
			// Continue to retry after the back‑off.
			return deliverWebhook(ctx, hook, payload)
		case <-ctx.Done():
			// Context cancelled – abort retry.
			return ctx.Err()
		}
	}

	// For other non‑2xx responses, treat as a failure (could be retried by the caller).
	return fmt.Errorf("webhook delivery failed with status %d", resp.StatusCode)
}

// parseRetryAfter interprets the Retry‑After header according to RFC 7231.
// It returns a duration to wait, or zero if parsing fails.
func parseRetryAfter(header string) time.Duration {
	if header == "" {
		return 0
	}
	// First try to parse as an integer number of seconds.
	if secs, err := strconv.Atoi(header); err == nil {
		return time.Duration(secs) * time.Second
	}
	// Fallback to HTTP-date format.
	if t, err := http.ParseTime(header); err == nil {
		return time.Until(t)
	}
	return 0
}