package webhook

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	modWebhook "github.com/elnahomenick123/Gitea/modules/webhook"
)

var httpClient = &http.Client{
	Timeout: 30 * time.Second,
	Transport: &http.Transport{
		MaxIdleConns:        100,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  false,
	},
}

const (
	maxRetries     = 3
	defaultBackoff = 5 * time.Second
)

func Deliver(ctx context.Context, task *modWebhook.DeliveryTask) *modWebhook.DeliveryResult {
	result := &modWebhook.DeliveryResult{
		Task: task,
	}

	if task.Webhook == nil || task.Webhook.URL == "" {
		result.Error = fmt.Errorf("webhook URL is empty")
		result.Status = modWebhook.HookStatusFailed
		return result
	}

	for attempt := 0; attempt <= maxRetries; attempt++ {
		select {
		case <-ctx.Done():
			result.Error = ctx.Err()
			result.Status = modWebhook.HookStatusFailed
			return result
		default:
		}

		code, body, retryAfter, err := doRequest(ctx, task)
		if err != nil {
			if ctx.Err() != nil {
				result.Error = ctx.Err()
				result.Status = modWebhook.HookStatusFailed
				return result
			}
			if attempt < maxRetries {
				backoff := calculateBackoff(attempt, nil)
				if !sleepWithContext(ctx, backoff) {
					result.Error = ctx.Err()
					result.Status = modWebhook.HookStatusFailed
					return result
				}
				continue
			}
			result.Error = err
			result.Status = modWebhook.HookStatusFailed
			return result
		}

		result.HTTPCode = code

		if code == http.StatusTooManyRequests {
			if attempt < maxRetries {
				backoff := calculateBackoff(attempt, retryAfter)
				if !sleepWithContext(ctx, backoff) {
					result.Error = ctx.Err()
					result.Status = modWebhook.HookStatusFailed
					return result
				}
				continue
			}
			result.Error = fmt.Errorf("rate limited after %d retries: %s", maxRetries, string(body))
			result.Status = modWebhook.HookStatusFailed
			return result
		}

		if code >= 200 && code < 300 {
			result.Status = modWebhook.HookStatusSuccess
			return result
		}

		result.Error = fmt.Errorf("unexpected HTTP status %d: %s", code, string(body))
		result.Status = modWebhook.HookStatusFailed
		return result
	}

	return result
}

func doRequest(ctx context.Context, task *modWebhook.DeliveryTask) (int, []byte, *time.Duration, error) {
	req, err := http.NewRequestWithContext(ctx, task.Webhook.HTTPMethod, task.Webhook.URL, bytes.NewReader(task.Payload))
	if err != nil {
		return 0, nil, nil, fmt.Errorf("failed to create request: %w", err)
	}

	for k, v := range task.Headers {
		req.Header[k] = v
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-GitHub-Event", string(task.Event))

	if task.Signature != "" {
		req.Header.Set("X-Hub-Signature-256", "sha256="+task.Signature)
	}

	resp, err := httpClient.Do(req)
	if err != nil {
		return 0, nil, nil, fmt.Errorf("HTTP request failed: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return resp.StatusCode, nil, nil, fmt.Errorf("failed to read response body: %w", err)
	}

	var retryAfter *time.Duration
	if ra := resp.Header.Get("Retry-After"); ra != "" {
		d, err := parseRetryAfter(ra)
		if err == nil {
			retryAfter = &d
		}
	}

	return resp.StatusCode, body, retryAfter, nil
}

func parseRetryAfter(val string) (time.Duration, error) {
	if seconds, err := strconv.Atoi(val); err == nil {
		return time.Duration(seconds) * time.Second, nil
	}
	if t, err := http.ParseTime(val); err == nil {
		d := time.Until(t)
		if d < 0 {
			d = 0
		}
		return d, nil
	}
	return 0, fmt.Errorf("cannot parse Retry-After: %s", val)
}

func calculateBackoff(attempt int, retryAfter *time.Duration) time.Duration {
	if retryAfter != nil {
		return *retryAfter
	}
	backoff := time.Duration(1<<uint(attempt)) * time.Second
	if backoff > 30*time.Second {
		backoff = 30 * time.Second
	}
	return backoff
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	select {
	case <-time.After(d):
		return true
	case <-ctx.Done():
		return false
	}
}

func GenerateSignature(payload []byte, secret string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil))
}

func computeSignature(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

func isRetryableStatus(code int) bool {
	return code == http.StatusTooManyRequests || code == http.StatusServiceUnavailable ||
		code == http.StatusGatewayTimeout || code == http.StatusBadGateway ||
		strings.HasPrefix(http.StatusText(code), "5")
}

func isSuccessStatus(code int) bool {
	return code >= 200 && code < 300
}
