package main

import (
	"context"
	"fmt"
	"time"

	"github.com/elnahomenick123/Gitea/pkg/webhook"
)

func main() {
	fmt.Println("Gitea Webhook Delivery Worker - Deadlock Fix")
	fmt.Println("====")

	w := webhook.NewDeliveryWorker(10 * time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := w.Deliver(ctx, "https://httpbin.org/post", []byte(`{"event":"push"}`))
	if err != nil {
		fmt.Printf("Delivery result: %v\n", err)
	} else {
		fmt.Println("Delivery succeeded!")
	}
	fmt.Printf("Stats: %+v\n", w.Stats())
}
