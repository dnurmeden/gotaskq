package usecase

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/nurmeden/gotaskq/internal/domain"
)

// resultStorage is the storage interface for persisting task results.
type resultStorage interface {
	SaveResult(ctx context.Context, result *domain.TaskResult) error
}

// ProcessUseCase orchestrates task execution, acknowledgement, and result storage.
type ProcessUseCase struct {
	storage resultStorage
	tasks   taskStorage
	logger  *slog.Logger
}

// NewProcessUseCase creates a new ProcessUseCase.
func NewProcessUseCase(tasks taskStorage, results resultStorage, logger *slog.Logger) *ProcessUseCase {
	return &ProcessUseCase{
		storage: results,
		tasks:   tasks,
		logger:  logger,
	}
}

// RecordSuccess records a successful task completion.
func (uc *ProcessUseCase) RecordSuccess(ctx context.Context, task *domain.Task, duration time.Duration) error {
	now := time.Now()
	task.Status = domain.TaskStatusCompleted
	task.CompletedAt = now
	task.UpdatedAt = now

	if err := uc.tasks.SaveTask(ctx, task); err != nil {
		return fmt.Errorf("record success: save task: %w", err)
	}

	result := &domain.TaskResult{
		TaskID:    task.ID,
		Status:    domain.TaskStatusCompleted,
		Duration:  duration,
		CreatedAt: now,
	}

	if err := uc.storage.SaveResult(ctx, result); err != nil {
		return fmt.Errorf("record success: save result: %w", err)
	}

	uc.logger.InfoContext(ctx, "task completed",
		slog.String("task_id", task.ID),
		slog.String("task_type", task.Type),
		slog.Duration("duration", duration),
	)

	return nil
}

// RecordFailure records a task failure with the error message.
func (uc *ProcessUseCase) RecordFailure(ctx context.Context, task *domain.Task, taskErr error, duration time.Duration) error {
	now := time.Now()
	task.Status = domain.TaskStatusFailed
	task.LastError = taskErr.Error()
	task.UpdatedAt = now

	if err := uc.tasks.SaveTask(ctx, task); err != nil {
		return fmt.Errorf("record failure: save task: %w", err)
	}

	result := &domain.TaskResult{
		TaskID:    task.ID,
		Status:    domain.TaskStatusFailed,
		Error:     taskErr.Error(),
		Duration:  duration,
		CreatedAt: now,
	}

	if err := uc.storage.SaveResult(ctx, result); err != nil {
		return fmt.Errorf("record failure: save result: %w", err)
	}

	uc.logger.ErrorContext(ctx, "task failed",
		slog.String("task_id", task.ID),
		slog.String("task_type", task.Type),
		slog.Any("error", taskErr),
		slog.Duration("duration", duration),
	)

	return nil
}

// MarkDead moves a task to the dead-letter state after all retries are exhausted.
func (uc *ProcessUseCase) MarkDead(ctx context.Context, task *domain.Task, lastErr error) error {
	now := time.Now()
	task.Status = domain.TaskStatusDead
	task.LastError = lastErr.Error()
	task.UpdatedAt = now

	if err := uc.tasks.SaveTask(ctx, task); err != nil {
		return fmt.Errorf("mark dead: save task: %w", err)
	}

	uc.logger.WarnContext(ctx, "task moved to dead-letter queue",
		slog.String("task_id", task.ID),
		slog.String("task_type", task.Type),
		slog.Int("retry_count", task.RetryCount),
		slog.Any("last_error", lastErr),
	)

	return nil
}