package webhook

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	modWebhook "github.com/elnahomenick123/Gitea/modules/webhook"
)

type WorkerPool struct {
	workers   int
	taskQueue chan *modWebhook.DeliveryTask
	results   chan *modWebhook.DeliveryResult
	wg        sync.WaitGroup
	cancel    context.CancelFunc
	running   atomic.Bool

	rateLimitMu    sync.Mutex
	rateLimitUntil map[string]time.Time
}

func NewWorkerPool(workers int) *WorkerPool {
	if workers <= 0 {
		workers = 5
	}
	return &WorkerPool{
		workers:        workers,
		taskQueue:      make(chan *modWebhook.DeliveryTask, 100),
		results:        make(chan *modWebhook.DeliveryResult, 100),
		rateLimitUntil: make(map[string]time.Time),
	}
}

func (wp *WorkerPool) Start(ctx context.Context) error {
	if wp.running.Load() {
		return nil
	}
	ctx, wp.cancel = context.WithCancel(ctx)
	wp.running.Store(true)

	for i := 0; i < wp.workers; i++ {
		wp.wg.Add(1)
		go wp.worker(ctx, i)
	}

	return nil
}

func (wp *WorkerPool) Stop(ctx context.Context) error {
	if !wp.running.Load() {
		return nil
	}
	if wp.cancel != nil {
		wp.cancel()
	}
	done := make(chan struct{})
	go func() {
		wp.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		return ctx.Err()
	}
	wp.running.Store(false)
	return nil
}

func (wp *WorkerPool) Queue(task *modWebhook.DeliveryTask) error {
	if !wp.running.Load() {
		return nil
	}
	select {
	case wp.taskQueue <- task:
		return nil
	default:
		return nil
	}
}

func (wp *WorkerPool) Results() <-chan *modWebhook.DeliveryResult {
	return wp.results
}

func (wp *WorkerPool) worker(ctx context.Context, id int) {
	defer wp.wg.Done()

	for {
		select {
		case <-ctx.Done():
			return
		case task, ok := <-wp.taskQueue:
			if !ok {
				return
			}

			if task.Webhook == nil {
				continue
			}

			if wp.isRateLimited(task.Webhook.URL) {
				if !wp.reEnqueueWithBackoff(ctx, task) {
					return
				}
				continue
			}

			result := Deliver(ctx, task)

			if result.HTTPCode == 429 {
				wp.markRateLimited(task.Webhook.URL)
			}

			select {
			case wp.results <- result:
			case <-ctx.Done():
				return
			}
		}
	}
}

func (wp *WorkerPool) isRateLimited(url string) bool {
	wp.rateLimitMu.Lock()
	defer wp.rateLimitMu.Unlock()

	until, ok := wp.rateLimitUntil[url]
	if !ok {
		return false
	}
	if time.Now().After(until) {
		delete(wp.rateLimitUntil, url)
		return false
	}
	return true
}

func (wp *WorkerPool) markRateLimited(url string) {
	wp.rateLimitMu.Lock()
	defer wp.rateLimitMu.Unlock()

	wp.rateLimitUntil[url] = time.Now().Add(10 * time.Second)
}

func (wp *WorkerPool) reEnqueueWithBackoff(ctx context.Context, task *modWebhook.DeliveryTask) bool {
	select {
	case <-time.After(1 * time.Second):
		select {
		case wp.taskQueue <- task:
			return true
		case <-ctx.Done():
			return false
		}
	case <-ctx.Done():
		return false
	}
}

type WebhookDispatcher struct {
	pool *WorkerPool
}

func NewWebhookDispatcher(workerCount int) *WebhookDispatcher {
	return &WebhookDispatcher{
		pool: NewWorkerPool(workerCount),
	}
}

func (d *WebhookDispatcher) Start(ctx context.Context) error {
	return d.pool.Start(ctx)
}

func (d *WebhookDispatcher) Stop(ctx context.Context) error {
	return d.pool.Stop(ctx)
}

func (d *WebhookDispatcher) Dispatch(ctx context.Context, webhook *modWebhook.Webhook, event modWebhook.HookEvent, payload []byte) error {
	task := &modWebhook.DeliveryTask{
		Webhook:    webhook,
		Event:      event,
		Payload:    payload,
		HTTPMethod: webhook.HTTPMethod,
	}
	return d.pool.Queue(task)
}

func (d *WebhookDispatcher) Results() <-chan *modWebhook.DeliveryResult {
	return d.pool.Results()
}
