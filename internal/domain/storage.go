package domain

import "context"

// Storage defines the interface for persistent task and result storage.
type Storage interface {
	// SaveTask persists a task to the store. It performs an upsert —
	// creating the task if it doesn't exist or updating it if it does.
	SaveTask(ctx context.Context, task *Task) error

	// GetTask retrieves a task by its ID.
	// Returns ErrTaskNotFound if the task does not exist.
	GetTask(ctx context.Context, id string) (*Task, error)

	// SaveResult persists the outcome of a processed task.
	SaveResult(ctx context.Context, result *TaskResult) error

	// GetResult retrieves the result for a given task ID.
	// Returns ErrTaskNotFound if no result exists.
	GetResult(ctx context.Context, taskID string) (*TaskResult, error)

	// Close releases all resources held by the storage.
	Close() error
}