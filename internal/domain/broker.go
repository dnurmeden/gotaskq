package domain

import "context"

// Broker defines the interface for a message broker that manages task queues.
// Implementations must provide at-least-once delivery semantics.
type Broker interface {
	// Enqueue adds a task to the specified queue.
	// It respects the task's priority and delay settings.
	Enqueue(ctx context.Context, task *Task) error

	// Dequeue retrieves the next task from the given queue, blocking until
	// a task is available or the context is cancelled.
	// Tasks are returned in priority order.
	Dequeue(ctx context.Context, queue string) (*Task, error)

	// Ack acknowledges successful processing of a task, removing it
	// from the in-flight set.
	Ack(ctx context.Context, taskID string) error

	// Nack signals that task processing failed. The broker may re-enqueue
	// the task for retry depending on the task's retry policy.
	Nack(ctx context.Context, taskID string) error

	// Close releases all resources held by the broker.
	Close() error
}