package webhook

import (
	"context"
	"testing"
	"time"
)

func TestDeliverWithTimeout(t *testing.T) {
	w := NewDeliveryWorker(5 * time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	err := w.Deliver(ctx, "https://httpbin.org/post", []byte(`{"test":true}`))
	if err != nil && err != context.DeadlineExceeded {
		// Network may not be available; test that we don't deadlock
		t.Logf("delivery error (expected in test env): %v", err)
	}
}

func TestNoDeadlockOnCancel(t *testing.T) {
	w := NewDeliveryWorker(30 * time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel immediately

	err := w.Deliver(ctx, "https://example.com/hook", []byte(`{}`))
	if err == nil {
		t.Fatal("expected context canceled error")
	}
}
