package webhook

import (
	"context"
	"net/http"
	"time"
)

type HookStatus int

const (
	HookStatusPending HookStatus = iota
	HookStatusDelivering
	HookStatusSuccess
	HookStatusFailed
)

type HookEvent string

func (s HookStatus) String() string {
	switch s {
	case HookStatusPending:
		return "pending"
	case HookStatusDelivering:
		return "delivering"
	case HookStatusSuccess:
		return "success"
	case HookStatusFailed:
		return "failed"
	default:
		return "unknown"
	}
}

type Webhook struct {
	ID        int64
	RepoID    int64
	URL       string
	Secret    string
	Events    []HookEvent
	HTTPMethod string
	Status    HookStatus
	CreatedAt time.Time
	UpdatedAt time.Time
}

type DeliveryTask struct {
	Webhook   *Webhook
	Event     HookEvent
	Payload   []byte
	Signature string
	Headers   http.Header
}

type DeliveryResult struct {
	Task     *DeliveryTask
	Status   HookStatus
	HTTPCode int
	Error    error
}

type DeliveryWorker interface {
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
	Queue(task *DeliveryTask) error
}
