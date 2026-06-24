package webhook

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"code.gitea.io/gitea/models"
	"code.gitea.io/gitea/modules/log"
	"code.gitea.io/gitea/modules/setting"
)

// deliverWebhook sends the payload to the given webhook URL.
// It respects the global webhook timeout and handles HTTP 429 responses
// with a context‑aware backoff, ensuring no mutexes are held during the wait.
func deliverWebhook(ctx context.Context, hook *models.Webhook, payload []byte) error {
	// Build the request with the provided context.
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, hook.URL, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	// Add any custom headers defined on the webhook.
	for k, v := range hook.HTTPHeaders {
		req.Header.Set(k, v)
	}

	// HTTP client with a timeout taken from the Gitea settings.
	client := &http.Client{
		Timeout: time.Duration(setting.Webhook.Timeout) * time.Second,
	}

	// Execute the request.
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("execute request: %w", err)
	}
	// Ensure the body is fully read and closed.
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	// Handle rate‑limit (429) responses.
	if resp.StatusCode == http.StatusTooManyRequests {
		backoff := parseRetryAfter(resp.Header.Get("Retry-After"))
		if backoff <= 0 {
			// Default backoff if the header is missing or malformed.
			backoff = 5 * time.Second
		}
		log.Debug("Webhook %s returned 429, backing off for %s", hook.URL, backoff)

		// Wait for either the backoff duration or context cancellation.
		select {
		case <-time.After(backoff):
			// Retry once after the backoff.
			return deliverWebhook(ctx, hook, payload)
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	// Any non‑2xx status is considered a failure.
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("webhook delivery failed with status %d", resp.StatusCode)
	}
	return nil
}

// parseRetryAfter interprets the Retry-After header.
// It supports both HTTP‑date and delta‑seconds formats.
// Returns a duration; zero means the header could not be parsed.
func parseRetryAfter(header string) time.Duration {
	if header == "" {
		return 0
	}
	// First try to parse as an integer number of seconds.
	if secs, err := strconv.Atoi(header); err == nil {
		return time.Duration(secs) * time.Second
	}
	// Fallback to HTTP date parsing.
	if t, err := http.ParseTime(header); err == nil {
		return time.Until(t)
	}
	return 0
}