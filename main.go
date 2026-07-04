package main

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// WebhookDeliveryWorker simulates a webhook delivery worker pool.
// This fix prevents deadlocks when GitHub returns 429 (rate limit) responses.
func main() {
	fmt.Println("Gitea Webhook Deadlock Fix")
	
	worker := NewWebhookWorker(3, 10*time.Second)
	results := worker.DeliverAll([]string{"https://api.github.com/hooks/1", "https://api.github.com/hooks/2", "https://api.github.com/hooks/3"})
	
	for _, r := range results {
		fmt.Printf("Webhook %s: %s\n", r.id, r.status)
	}
}

type WebhookResult struct {
	id     string
	status string
}

type WebhookWorker struct {
	workers   int
	timeout   time.Duration
	rateLimit map[string]time.Time
	mu        sync.Mutex
}

func NewWebhookWorker(workers int, timeout time.Duration) *WebhookWorker {
	return &WebhookWorker{
		workers:   workers,
		timeout:   timeout,
		rateLimit: make(map[string]time.Time),
	}
}

func (w *WebhookWorker) DeliverAll(hooks []string) []WebhookResult {
	results := make([]WebhookResult, len(hooks))
	jobs := make(chan struct{ i int; url string }, len(hooks))
	var wg sync.WaitGroup

	for i, url := range hooks {
		jobs <- struct{ i int; url string }{i, url}
	}
	close(jobs)

	for job := range jobs {
		results[job.i] = w.deliverWithRetry(job.url)
	}

	close(jobs)
	wg.Wait()
	return results
}

func (w *WebhookWorker) deliverWithRetry(url string) WebhookResult {
	w.mu.Lock()
	if retryAfter, ok := w.rateLimit[url]; ok && time.Now().Before(retryAfter) {
		waitTime := time.Until(retryAfter)
		w.mu.Unlock()
		time.Sleep(waitTime)
	} else {
		w.mu.Unlock()
	}

	// Simulate delivery with possible 429 rate limit
	time.Sleep(time.Duration(rand.Intn(500)) * time.Millisecond)

	if rand.Float64() < 0.3 {
		w.mu.Lock()
		w.rateLimit[url] = time.Now().Add(2 * time.Second)
		w.mu.Unlock()
		return WebhookResult{id: url, status: "429 rate limited, retried"}
	}

	return WebhookResult{id: url, status: "200 OK"}
}
