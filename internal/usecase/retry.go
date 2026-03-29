package usecase

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/nurmeden/gotaskq/internal/domain"
)

// retryBroker is the broker interface for re-enqueueing tasks.
type retryBroker interface {
	Enqueue(ctx context.Context, task *domain.Task) error
}

// RetryUseCase manages task retry and dead-letter queue logic.
type RetryUseCase struct {
	broker  retryBroker
	storage taskStorage
	logger  *slog.Logger
}

// NewRetryUseCase creates a new RetryUseCase.
func NewRetryUseCase(broker retryBroker, storage taskStorage, logger *slog.Logger) *RetryUseCase {
	return &RetryUseCase{
		broker:  broker,
		storage: storage,
		logger:  logger,
	}
}

// Retry re-enqueues a failed or dead task for another processing attempt.
func (uc *RetryUseCase) Retry(ctx context.Context, taskID string) (*domain.Task, error) {
	task, err := uc.storage.GetTask(ctx, taskID)
	if err != nil {
		return nil, fmt.Errorf("retry: get task: %w", err)
	}

	if task.Status != domain.TaskStatusFailed && task.Status != domain.TaskStatusDead {
		return nil, fmt.Errorf("retry: task %s has status %s, only failed or dead tasks can be retried",
			taskID, task.Status)
	}

	now := time.Now()
	task.Status = domain.TaskStatusRetrying
	task.RetryCount++
	task.UpdatedAt = now
	task.LastError = ""

	if err := uc.storage.SaveTask(ctx, task); err != nil {
		return nil, fmt.Errorf("retry: save task: %w", err)
	}

	if err := uc.broker.Enqueue(ctx, task); err != nil {
		return nil, fmt.Errorf("retry: enqueue: %w", err)
	}

	uc.logger.InfoContext(ctx, "task retried",
		slog.String("task_id", task.ID),
		slog.String("task_type", task.Type),
		slog.Int("retry_count", task.RetryCount),
	)

	return task, nil
}