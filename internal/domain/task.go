// Package domain defines core entities and interfaces for the task queue.
// It has zero external imports — all dependencies point inward toward this package.
package domain

import (
	"time"
)

// Priority represents the urgency level of a task.
// Higher numeric values indicate higher priority.
type Priority int

const (
	// PriorityLow is for background tasks that can wait.
	PriorityLow Priority = iota + 1
	// PriorityDefault is the standard priority for most tasks.
	PriorityDefault
	// PriorityHigh is for tasks that should be processed before default.
	PriorityHigh
	// PriorityCritical is for tasks that must be processed immediately.
	PriorityCritical
)

// String returns the human-readable name of the priority level.
func (p Priority) String() string {
	switch p {
	case PriorityLow:
		return "low"
	case PriorityDefault:
		return "default"
	case PriorityHigh:
		return "high"
	case PriorityCritical:
		return "critical"
	default:
		return "unknown"
	}
}

// TaskStatus represents the current state of a task in its lifecycle.
type TaskStatus string

const (
	// TaskStatusPending means the task is waiting in the queue to be picked up.
	TaskStatusPending TaskStatus = "pending"
	// TaskStatusActive means a worker is currently processing the task.
	TaskStatusActive TaskStatus = "active"
	// TaskStatusCompleted means the task has been successfully processed.
	TaskStatusCompleted TaskStatus = "completed"
	// TaskStatusFailed means the task failed but may be retried.
	TaskStatusFailed TaskStatus = "failed"
	// TaskStatusRetrying means the task failed and is scheduled for retry.
	TaskStatusRetrying TaskStatus = "retrying"
	// TaskStatusDead means the task has exhausted all retries and moved to dead-letter queue.
	TaskStatusDead TaskStatus = "dead"
	// TaskStatusScheduled means the task is delayed and waiting for its execution time.
	TaskStatusScheduled TaskStatus = "scheduled"
)

// Task represents a unit of work to be processed by a worker.
type Task struct {
	// ID is a unique identifier for the task (UUID v4).
	ID string
	// Type identifies the kind of work to be performed (e.g., "send_email").
	Type string
	// Payload is the serialized task data passed to the handler.
	Payload []byte
	// Queue is the name of the queue this task belongs to.
	Queue string
	// Priority determines the processing order relative to other tasks.
	Priority Priority
	// Status is the current lifecycle state of the task.
	Status TaskStatus

	// MaxRetries is the maximum number of retry attempts after failure.
	MaxRetries int
	// RetryCount tracks how many times this task has been retried.
	RetryCount int
	// Timeout is the maximum duration allowed for processing this task.
	Timeout time.Duration
	// Delay postpones the task execution by the specified duration.
	Delay time.Duration
	// UniqueFor prevents duplicate tasks of the same type and payload within this window.
	UniqueFor time.Duration

	// CreatedAt is the timestamp when the task was created.
	CreatedAt time.Time
	// UpdatedAt is the timestamp of the last status change.
	UpdatedAt time.Time
	// ScheduledAt is the time when the task should be executed (for delayed tasks).
	ScheduledAt time.Time
	// CompletedAt is the timestamp when the task finished processing.
	CompletedAt time.Time

	// LastError stores the error message from the most recent failed attempt.
	LastError string
}
