// Package usecase contains the business logic layer for the task queue.
// Use cases depend only on domain interfaces and are agnostic to infrastructure.
package usecase

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/nurmeden/gotaskq/internal/domain"
)

// taskBroker is the broker interface consumed by EnqueueUseCase.
type taskBroker interface {
	Enqueue(ctx context.Context, task *domain.Task) error
}

// taskStorage is the storage interface consumed by use cases that persist tasks.
type taskStorage interface {
	SaveTask(ctx context.Context, task *domain.Task) error
	GetTask(ctx context.Context, id string) (*domain.Task, error)
}

// EnqueueUseCase handles submitting new tasks to the queue.
type EnqueueUseCase struct {
	broker  taskBroker
	storage taskStorage
	logger  *slog.Logger
}

// NewEnqueueUseCase creates a new EnqueueUseCase.
func NewEnqueueUseCase(broker taskBroker, storage taskStorage, logger *slog.Logger) *EnqueueUseCase {
	return &EnqueueUseCase{
		broker:  broker,
		storage: storage,
		logger:  logger,
	}
}

// Execute validates and enqueues a task, persisting it to storage.
func (uc *EnqueueUseCase) Execute(ctx context.Context, task *domain.Task) error {
	if task.Type == "" {
		return fmt.Errorf("enqueue: %w", fmt.Errorf("task type is required"))
	}

	// Persist the task first for audit trail.
	if err := uc.storage.SaveTask(ctx, task); err != nil {
		return fmt.Errorf("enqueue: save task: %w", err)
	}

	// Enqueue to the broker for processing.
	if err := uc.broker.Enqueue(ctx, task); err != nil {
		return fmt.Errorf("enqueue: broker: %w", err)
	}

	uc.logger.InfoContext(ctx, "task enqueued",
		slog.String("task_id", task.ID),
		slog.String("task_type", task.Type),
		slog.String("queue", task.Queue),
		slog.String("priority", task.Priority.String()),
	)

	return nil
}