package usecase

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/nurmeden/gotaskq/internal/domain"
)

// scheduleBroker is the broker interface for scheduling tasks.
type scheduleBroker interface {
	Enqueue(ctx context.Context, task *domain.Task) error
}

// ScheduleUseCase handles scheduling tasks for future execution.
type ScheduleUseCase struct {
	broker  scheduleBroker
	storage taskStorage
	logger  *slog.Logger
}

// NewScheduleUseCase creates a new ScheduleUseCase.
func NewScheduleUseCase(broker scheduleBroker, storage taskStorage, logger *slog.Logger) *ScheduleUseCase {
	return &ScheduleUseCase{
		broker:  broker,
		storage: storage,
		logger:  logger,
	}
}

// ScheduleDelayed submits a task with a delay.
func (uc *ScheduleUseCase) ScheduleDelayed(ctx context.Context, task *domain.Task, delay time.Duration) error {
	now := time.Now()
	task.Delay = delay
	task.Status = domain.TaskStatusScheduled
	task.ScheduledAt = now.Add(delay)
	task.UpdatedAt = now

	if err := uc.storage.SaveTask(ctx, task); err != nil {
		return fmt.Errorf("schedule delayed: save task: %w", err)
	}

	if err := uc.broker.Enqueue(ctx, task); err != nil {
		return fmt.Errorf("schedule delayed: enqueue: %w", err)
	}

	uc.logger.InfoContext(ctx, "task scheduled",
		slog.String("task_id", task.ID),
		slog.String("task_type", task.Type),
		slog.Time("scheduled_at", task.ScheduledAt),
	)

	return nil
}