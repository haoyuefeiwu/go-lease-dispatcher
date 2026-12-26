package dispatcher

import (
	"encoding/json"
	"errors"
	"time"
)

// TaskStatus represents the lifecycle state of a dispatched task.
type TaskStatus string

const (
	StatusPending   TaskStatus = "pending"
	StatusLeased    TaskStatus = "leased"
	StatusSucceeded TaskStatus = "succeeded"
	StatusFailed    TaskStatus = "failed"
	StatusDead      TaskStatus = "dead"
)

var (
	// ErrInvalidInput indicates a malformed request payload or missing required field.
	ErrInvalidInput = errors.New("invalid input")
	// ErrQueueFull indicates the pending queue has reached its configured backpressure limit.
	ErrQueueFull = errors.New("pending queue is full")
	// ErrNotFound indicates the requested task does not exist.
	ErrNotFound = errors.New("task not found")
	// ErrStaleFencingToken indicates a worker tried to mutate a task with an outdated fencing token or wrong worker ID.
	ErrStaleFencingToken = errors.New("stale fencing token or lease owner mismatch")
	// ErrLeaseExpired indicates the worker's lease has already expired and can no longer be committed or renewed.
	ErrLeaseExpired = errors.New("lease expired")
	// ErrInvalidTransition indicates an operation is not valid for the task's current status.
	ErrInvalidTransition = errors.New("invalid task state transition")
	// ErrClosed indicates the dispatcher has shut down and no longer accepts mutations.
	ErrClosed = errors.New("dispatcher is closed")
)

// SubmitRequest defines the parameters for enqueueing a new task.
type SubmitRequest struct {
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
	MaxAttempts    int             `json:"max_attempts,omitempty"`
}

// SubmitResult wraps the created or deduplicated task returned by Submit.
type SubmitResult struct {
	Task      Task `json:"task"`
	Deduplicated bool `json:"deduplicated"`
}

// Task captures the full durable state of a unit of work.
type Task struct {
	ID             string          `json:"id"`
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
	Status         TaskStatus      `json:"status"`
	Attempts       int             `json:"attempts"`
	MaxAttempts    int             `json:"max_attempts"`
	LeaseOwner     string          `json:"lease_owner,omitempty"`
	FencingToken   uint64          `json:"fencing_token"`
	LeaseExpiresAt *time.Time      `json:"lease_expires_at,omitempty"`
	Result         json.RawMessage `json:"result,omitempty"`
	LastError      string          `json:"last_error,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
}

// Lease is granted to a worker when it claims a pending task.
// Workers must echo both WorkerID and FencingToken on every Renew, Ack, or Nack call.
type Lease struct {
	TaskID         string          `json:"task_id"`
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	WorkerID       string          `json:"worker_id"`
	FencingToken   uint64          `json:"fencing_token"`
	Attempt        int             `json:"attempt"`
	MaxAttempts    int             `json:"max_attempts"`
	LeaseExpiresAt time.Time       `json:"lease_expires_at"`
}

// MetricsSnapshot exposes point-in-time operational telemetry for observability.
type MetricsSnapshot struct {
	Submitted        uint64 `json:"submitted"`
	IdempotentHits   uint64 `json:"idempotent_hits"`
	Leased           uint64 `json:"leased"`
	Renewed          uint64 `json:"renewed"`
	Succeeded        uint64 `json:"succeeded"`
	Failed           uint64 `json:"failed"`
	DeadLettered     uint64 `json:"dead_lettered"`
	Reaped           uint64 `json:"reaped"`
	FencingRejects   uint64 `json:"fencing_rejects"`
	QueueFullRejects uint64 `json:"queue_full_rejects"`
	PendingDepth     int    `json:"pending_depth"`
	ActiveLeases     int    `json:"active_leases"`
	TotalTasks       int    `json:"total_tasks"`
}
