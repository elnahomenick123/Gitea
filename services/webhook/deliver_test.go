package webhook

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	modWebhook "github.com/elnahomenick123/Gitea/modules/webhook"
)

func TestDeliver_Success(t *testing.T) {
	var received atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received.Store(true)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	task := &modWebhook.DeliveryTask{
		Webhook: &modWebhook.Webhook{
			URL:        server.URL,
			HTTPMethod: "POST",
		},
		Event:   "push",
		Payload: []byte(`{"test": true}`),
	}

	result := Deliver(ctx, task)
	if result.Error != nil {
		t.Fatalf("unexpected error: %v", result.Error)
	}
	if result.Status != modWebhook.HookStatusSuccess {
		t.Fatalf("expected success, got %v", result.Status)
	}
	if !received.Load() {
		t.Fatal("server did not receive request")
	}
}

func TestDeliver_RateLimitThenSuccess(t *testing.T) {
	var attempt atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempt.Add(1)
		if n == 1 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	task := &modWebhook.DeliveryTask{
		Webhook: &modWebhook.Webhook{
			URL:        server.URL,
			HTTPMethod: "POST",
		},
		Event:   "push",
		Payload: []byte(`{"test": true}`),
	}

	result := Deliver(ctx, task)
	if result.Error != nil {
		t.Fatalf("unexpected error: %v", result.Error)
	}
	if result.Status != modWebhook.HookStatusSuccess {
		t.Fatalf("expected success, got %v", result.Status)
	}
	if n := attempt.Load(); n != 2 {
		t.Fatalf("expected 2 attempts, got %d", n)
	}
}

func TestDeliver_RateLimitExhausted(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "0")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	task := &modWebhook.DeliveryTask{
		Webhook: &modWebhook.Webhook{
			URL:        server.URL,
			HTTPMethod: "POST",
		},
		Event:   "push",
		Payload: []byte(`{"test": true}`),
	}

	result := Deliver(ctx, task)
	if result.Error == nil {
		t.Fatal("expected error, got nil")
	}
	if result.Status != modWebhook.HookStatusFailed {
		t.Fatalf("expected failed, got %v", result.Status)
	}
}

func TestDeliver_ContextCancellation(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "10")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	task := &modWebhook.DeliveryTask{
		Webhook: &modWebhook.Webhook{
			URL:        server.URL,
			HTTPMethod: "POST",
		},
		Event:   "push",
		Payload: []byte(`{"test": true}`),
	}

	start := time.Now()
	result := Deliver(ctx, task)
	elapsed := time.Since(start)

	if elapsed > 2*time.Second {
		t.Fatalf("context cancellation took too long: %v", elapsed)
	}
	if result.Error == nil {
		t.Fatal("expected context error, got nil")
	}
	if result.Status != modWebhook.HookStatusFailed {
		t.Fatalf("expected failed, got %v", result.Status)
	}
}

func TestDeliver_EmptyURL(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	task := &modWebhook.DeliveryTask{
		Webhook: &modWebhook.Webhook{
			URL:        "",
			HTTPMethod: "POST",
		},
		Event:   "push",
		Payload: []byte(`{"test": true}`),
	}

	result := Deliver(ctx, task)
	if result.Error == nil {
		t.Fatal("expected error for empty URL")
	}
	if result.Status != modWebhook.HookStatusFailed {
		t.Fatalf("expected failed, got %v", result.Status)
	}
}

func TestParseRetryAfter_Seconds(t *testing.T) {
	d, err := parseRetryAfter("5")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if d != 5*time.Second {
		t.Fatalf("expected 5s, got %v", d)
	}
}

func TestWorkerPool_RespectsRateLimit(t *testing.T) {
	var count atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count.Add(1)
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer server.Close()

	pool := NewWorkerPool(2)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := pool.Start(ctx); err != nil {
		t.Fatalf("failed to start pool: %v", err)
	}
	defer pool.Stop(context.Background())

	for i := 0; i < 5; i++ {
		task := &modWebhook.DeliveryTask{
			Webhook: &modWebhook.Webhook{
				URL:        server.URL,
				HTTPMethod: "POST",
			},
			Event:   "push",
			Payload: []byte(`{"test": true}`),
		}
		if err := pool.Queue(task); err != nil {
			t.Fatalf("failed to queue task: %v", err)
		}
	}

	time.Sleep(2 * time.Second)
	pool.Stop(ctx)

	n := count.Load()
	if n == 0 {
		t.Fatal("expected at least one request to server")
	}
}

func TestWorkerPool_DoesNotBlockOtherEndpoints(t *testing.T) {
	rateLimited := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer rateLimited.Close()

	var okCount atomic.Int32
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		okCount.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer healthy.Close()

	pool := NewWorkerPool(3)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := pool.Start(ctx); err != nil {
		t.Fatalf("failed to start pool: %v", err)
	}
	defer pool.Stop(context.Background())

	for i := 0; i < 10; i++ {
		target := rateLimited.URL
		if i%2 == 0 {
			target = healthy.URL
		}
		task := &modWebhook.DeliveryTask{
			Webhook: &modWebhook.Webhook{
				URL:        target,
				HTTPMethod: "POST",
			},
			Event:   "push",
			Payload: []byte(`{"test": true}`),
		}
		pool.Queue(task)
	}

	done := make(chan struct{})
	go func() {
		for range pool.Results() {
		}
		close(done)
	}()

	time.Sleep(3 * time.Second)
	pool.Stop(ctx)
	<-done

	if n := okCount.Load(); n == 0 {
		t.Fatal("expected healthy endpoint to receive requests while rate-limited endpoint is backed off")
	}
}

func TestWorkerPool_GracefulShutdown(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	pool := NewWorkerPool(2)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := pool.Start(ctx); err != nil {
		t.Fatalf("failed to start pool: %v", err)
	}

	for i := 0; i < 3; i++ {
		task := &modWebhook.DeliveryTask{
			Webhook: &modWebhook.Webhook{
				URL:        server.URL,
				HTTPMethod: "POST",
			},
			Event:   "push",
			Payload: []byte(`{"test": true}`),
		}
		pool.Queue(task)
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer shutdownCancel()

	if err := pool.Stop(shutdownCtx); err != nil {
		t.Fatalf("shutdown should complete within context deadline: %v", err)
	}
}

func TestSleepWithContext_Cancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	start := time.Now()
	ok := sleepWithContext(ctx, 10*time.Second)
	elapsed := time.Since(start)

	if ok {
		t.Fatal("expected sleep to be cancelled")
	}
	if elapsed > time.Second {
		t.Fatalf("cancelled sleep took too long: %v", elapsed)
	}
}

func TestCalculateBackoff_ExponentialWithCap(t *testing.T) {
	tests := []struct {
		attempt int
		expected time.Duration
	}{
		{0, 1 * time.Second},
		{1, 2 * time.Second},
		{2, 4 * time.Second},
		{3, 8 * time.Second},
		{4, 16 * time.Second},
		{5, 30 * time.Second},
		{10, 30 * time.Second},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("attempt_%d", tt.attempt), func(t *testing.T) {
			d := calculateBackoff(tt.attempt, nil)
			if d != tt.expected {
				t.Fatalf("attempt %d: expected %v, got %v", tt.attempt, tt.expected, d)
			}
		})
	}
}

func TestCalculateBackoff_RetryAfterPreferred(t *testing.T) {
	ra := 3 * time.Second
	d := calculateBackoff(0, &ra)
	if d != 3*time.Second {
		t.Fatalf("expected retry-after to take precedence, got %v", d)
	}
}
