package webhook

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"code.gitea.io/gitea/modules/log"
	"code.gitea.io/gitea/modules/queue"
	"code.gitea.io/gitea/modules/util"
)

// DeliverWebhook delivers a webhook.
func DeliverWebhook(ctx context.Context, task *queue.Task) {
	// Get the webhook information
	webhook, err := GetWebhookByID(task.Payload.(*webhookPayload).ID)
	if err != nil {
		log.Error("GetWebhookByID: %v", err)
		return
	}

	// Create a context with a timeout for the webhook delivery
	timeoutCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	// Prepare the HTTP request
	req, err := http.NewRequest("POST", webhook.URL, webhook.Content)
	if err != nil {
		log.Error("NewRequest: %v", err)
		return
	}

	// Set the HTTP headers
	req.Header.Set("Content-Type", webhook.ContentType)

	// Send the HTTP request
	resp, err := webhook.HTTPClient.Do(req)
	if err != nil {
		log.Error("Do: %v", err)
		return
	}
	defer resp.Body.Close()

	// Check the HTTP status code
	if resp.StatusCode == http.StatusTooManyRequests {
		// Handle rate limiting
		retryAfter, err := getRetryAfterHeader(resp)
		if err != nil {
			log.Error("getRetryAfterHeader: %v", err)
			return
		}

		// Sleep for the specified duration
		go func() {
			time.Sleep(retryAfter)
			// Put the task back into the queue
			if err := queue.GetManager().Push(task); err != nil {
				log.Error("Push: %v", err)
			}
		}()

		return
	}

	// Check if the request was successful
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		log.Error("Webhook delivery failed: %s", resp.Status)
		return
	}
}

// getRetryAfterHeader extracts the Retry-After header from the HTTP response.
func getRetryAfterHeader(resp *http.Response) (time.Duration, error) {
	retryAfterHeader := resp.Header.Get("Retry-After")
	if retryAfterHeader == "" {
		retryAfterHeader = resp.Header.Get("X-RateLimit-Reset")
		if retryAfterHeader != "" {
			resetTime, err := time.Parse(http.TimeFormat, retryAfterHeader)
			if err != nil {
				return 0, err
			}
			return time.Until(resetTime), nil
		}
		return 0, fmt.Errorf("no Retry-After or X-RateLimit-Reset header found")
	}

	retryAfter, err := time.ParseDuration(retryAfterHeader + "s")
	if err != nil {
		return 0, err
	}

	return retryAfter, nil
}
