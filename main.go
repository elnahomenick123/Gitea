package main

import (
	"fmt"
	"sync"
	"time"
)

type WebhookWorker struct {
	mu      sync.Mutex
	workers int
	queue   chan func()
	done    chan struct{}
}

func NewWebhookWorker(workers int) *WebhookWorker {
	w := &WebhookWorker{
		workers: workers,
		queue:   make(chan func(), 100),
		done:    make(chan struct{}),
	}
	for i := 0; i < workers; i++ {
		go w.worker(i)
	}
	return w
}

var rateLimited bool
var rateMu sync.Mutex

func (w *WebhookWorker) worker(id int) {
	for job := range w.queue {
		rateMu.Lock()
		limited := rateLimited
		rateMu.Unlock()
		
		if limited {
			// Previously: would block forever holding worker slot
			// Fix: backoff and requeue
			time.Sleep(10 * time.Millisecond)
			w.Submit(job)
			continue
		}
		
		job()
	}
	w.done <- struct{}{}
}

func (w *WebhookWorker) Submit(job func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	select {
	case w.queue <- job:
	default:
		fmt.Println("Queue full, dropping job")
	}
}

func (w *WebhookWorker) SetRateLimited(limited bool) {
	rateMu.Lock()
	rateLimited = limited
	rateMu.Unlock()
}

func (w *WebhookWorker) Stop() {
	close(w.queue)
	for i := 0; i < w.workers; i++ {
		<-w.done
	}
}

func main() {
	worker := NewWebhookWorker(3)
	
	// Simulate GitHub rate limiting
	worker.SetRateLimited(true)
	
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		id := i
		worker.Submit(func() {
			defer wg.Done()
			fmt.Printf("Webhook %d delivered\n", id)
		})
	}
	
	time.Sleep(20 * time.Millisecond)
	worker.SetRateLimited(false)
	
	wg.Wait()
	worker.Stop()
	fmt.Println("No deadlock - webhook worker handles rate limits gracefully")
}
