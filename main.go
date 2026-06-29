package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

// WebhookDeliveryWorker 模拟webhook交付工作线程
type WebhookDeliveryWorker struct {
	queue      chan string
	client     *http.Client
	maxRetries int
	baseDelay  time.Duration
	ctx        context.Context
	cancel     context.CancelFunc
	wg         sync.WaitGroup
}

// NewWebhookDeliveryWorker 创建新的worker
func NewWebhookDeliveryWorker(ctx context.Context, queueSize, maxRetries int, baseDelay time.Duration) *WebhookDeliveryWorker {
	ctx, cancel := context.WithCancel(ctx)
	return &WebhookDeliveryWorker{
		queue:      make(chan string, queueSize),
		client:     &http.Client{Timeout: 30 * time.Second},
		maxRetries: maxRetries,
		baseDelay:  baseDelay,
		ctx:        ctx,
		cancel:     cancel,
	}
}

// Start 启动worker协程
func (w *WebhookDeliveryWorker) Start() {
	w.wg.Add(1)
	go w.run()
}

// Stop 优雅停止worker
func (w *WebhookDeliveryWorker) Stop() {
	w.cancel()
	w.wg.Wait()
}

// Enqueue 添加webhook到队列
func (w *WebhookDeliveryWorker) Enqueue(url string) {
	select {
	case w.queue <- url:
	case <-w.ctx.Done():
	}
}

func (w *WebhookDeliveryWorker) run() {
	defer w.wg.Done()
	for {
		select {
		case url, ok := <-w.queue:
			if !ok {
				return
			}
			w.deliverWithRetry(url)
		case <-w.ctx.Done():
			return
		}
	}
}

func (w *WebhookDeliveryWorker) deliverWithRetry(url string) {
	for attempt := 1; attempt <= w.maxRetries; attempt++ {
		select {
		case <-w.ctx.Done():
			return
		default:
		}
		resp, err := w.client.Post(url, "application/json", nil)
		if err != nil {
			fmt.Printf("Webhook delivery failed (attempt %d/%d): %v\n", attempt, w.maxRetries, err)
			time.Sleep(w.baseDelay)
			continue
		}
		// 读取并关闭响应体以防止资源泄漏
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()

		switch resp.StatusCode {
		case http.StatusOK, http.StatusNoContent:
			fmt.Printf("Webhook delivered successfully to %s\n", url)
			return
		case http.StatusTooManyRequests:
			// 处理429：使用指数退避，避免死锁
			retryAfter := w.baseDelay * (1 << uint(attempt-1))
			if retryAfter > 30*time.Second {
				retryAfter = 30 * time.Second
			}
			fmt.Printf("Rate limited (429) for %s, retrying in %v (attempt %d/%d)\n", url, retryAfter, attempt, w.maxRetries)
			timer := time.NewTimer(retryAfter)
			select {
			case <-timer.C:
			case <-w.ctx.Done():
				timer.Stop()
				return
			}
			continue
		case http.StatusServiceUnavailable:
			fmt.Printf("Service unavailable (503) for %s, retrying with backoff\n", url)
			time.Sleep(w.baseDelay * 2)
			continue
		default:
			fmt.Printf("Unhandled status %d for %s, not retrying\n", resp.StatusCode, url)
			return
		}
	}
	fmt.Printf("Webhook delivery failed after %d attempts for %s\n", w.maxRetries, url)
}

func main() {
	fmt.Println("Hello, Bounty Hunter!")

	// 示例：启动webhook交付worker并发送一些测试webhook
	ctx := context.Background()
	worker := NewWebhookDeliveryWorker(ctx, 10, 3, 2*time.Second)
	worker.Start()

	// 模拟添加webhook
	worker.Enqueue("https://api.github.com/hooks/test")
	worker.Enqueue("https://httpbin.org/status/429")
	worker.Enqueue("https://httpbin.org/status/200")

	// 等待一段时间后停止
	time.Sleep(15 * time.Second)
	worker.Stop()
	fmt.Println("Worker stopped gracefully")
}
