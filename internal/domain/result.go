package domain

import "time"

// TaskResult stores the outcome of a processed task.
type TaskResult struct {
	// TaskID references the task that produced this result.
	TaskID string
	// Status is the final status of the task (completed or dead).
	Status TaskStatus
	// Output is the serialized result data from the handler.
	Output []byte
	// Error stores the error message if the task failed.
	Error string
	// Duration is how long the task took to process.
	Duration time.Duration
	// CreatedAt is when the result was recorded.
	CreatedAt time.Time
}