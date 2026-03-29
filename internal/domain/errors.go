package domain

import (
	"errors"
	"fmt"
)

// Sentinel errors for expected business cases.
var (
	// ErrTaskNotFound is returned when a task or result cannot be found by ID.
	ErrTaskNotFound = errors.New("task not found")
	// ErrQueueFull is returned when a queue has reached its capacity limit.
	ErrQueueFull = errors.New("queue is full")
	// ErrDuplicateTask is returned when a task with the same uniqueness key already exists.
	ErrDuplicateTask = errors.New("duplicate task within uniqueness window")
	// ErrHandlerNotFound is returned when no handler is registered for a task type.
	ErrHandlerNotFound = errors.New("no handler registered for task type")
	// ErrQueueEmpty is returned when dequeue is attempted on an empty queue.
	ErrQueueEmpty = errors.New("queue is empty")
	// ErrBrokerClosed is returned when an operation is attempted on a closed broker.
	ErrBrokerClosed = errors.New("broker is closed")
)

// RetryExhaustedError indicates a task has failed after all retry attempts.
type RetryExhaustedError struct {
	TaskID   string
	TaskType string
	Attempts int
	LastErr  error
}

// Error returns a human-readable description of the exhausted retry.
func (e *RetryExhaustedError) Error() string {
	return fmt.Sprintf("task %s (%s) failed after %d attempts: %v",
		e.TaskID, e.TaskType, e.Attempts, e.LastErr)
}

// Unwrap returns the underlying error from the last failed attempt.
func (e *RetryExhaustedError) Unwrap() error { return e.LastErr }