package webhook

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"
)

// DeliveryWorker manages webhook delivery with deadlock-free rate-limit handling.
type DeliveryWorker struct {
	client  *http.Client
	backoff BackoffStrategy
	mu      sync.Mutex
	stats   Stats
}

type BackoffStrategy struct {
	Initial time.Duration
	Max     time.Duration
}

type Stats struct {
	Delivered int
	Failed    int
	Retried   int
}

const maxWorkers = 10

// NewDeliveryWorker creates a delivery worker with context timeout protection.
func NewDeliveryWorker(timeout time.Duration) *DeliveryWorker {
	return &DeliveryWorker{
		client: &http.Client{Timeout: timeout},
		backoff: BackoffStrategy{
			Initial: 1 * time.Second,
			Max:     60 * time.Second,
		},
	}
}

// Deliver sends a webhook payload with rate-limit awareness and deadlock prevention.
func (dw *DeliveryWorker) Deliver(ctx context.Context, url string, payload []byte) error {
	if ctx == nil {
		ctx = context.Background()
	}

	// Prevent deadlock: context must have timeout
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
	}

	// Delivery with retry and backoff
	for i := 0; i < 5; i++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		err := dw.tryDeliver(ctx, url, payload)
		if err == nil {
			dw.mu.Lock()
			dw.stats.Delivered++
			dw.mu.Unlock()
			return nil
		}

		// On 429 (rate limit), backoff and retry
		if isRateLimit(err) {
			backoff := dw.backoff.Initial * (1 << i)
			if backoff > dw.backoff.Max {
				backoff = dw.backoff.Max
			}
			dw.mu.Lock()
			dw.stats.Retried++
			dw.mu.Unlock()
			log.Printf("rate limited, backing off %v", backoff)
			time.Sleep(backoff)
			continue
		}

		// Non-rate-limit error, fail fast
		dw.mu.Lock()
		dw.stats.Failed++
		dw.mu.Unlock()
		return fmt.Errorf("delivery failed: %w", err)
	}
	return fmt.Errorf("max retries exceeded for %s", url)
}

func (dw *DeliveryWorker) tryDeliver(ctx context.Context, url string, payload []byte) error {
	req, err := http.NewRequestWithContext(ctx, "POST", url, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := dw.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusTooManyRequests {
		return fmt.Errorf("HTTP 429: rate limited")
	}
	if resp.StatusCode >= 500 {
		return fmt.Errorf("HTTP %d: server error", resp.StatusCode)
	}
	return nil
}

func isRateLimit(err error) bool {
	return err != nil && (err.Error() == "HTTP 429: rate limited")
}

// Stats returns a copy of current delivery statistics.
func (dw *DeliveryWorker) Stats() Stats {
	dw.mu.Lock()
	defer dw.mu.Unlock()
	return dw.stats
}
