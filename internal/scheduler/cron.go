// Package scheduler manages periodic and delayed task scheduling.
package scheduler

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/nurmeden/gotaskq/internal/domain"
	"github.com/robfig/cron/v3"
)

// taskEnqueuer is the broker interface for scheduling tasks.
type taskEnqueuer interface {
	Enqueue(ctx context.Context, task *domain.Task) error
}

// CronEntry represents a registered cron job.
type CronEntry struct {
	Name     string
	Schedule string
	TaskType string
	Payload  any
	Queue    string
	Priority domain.Priority
}

// CronScheduler manages cron-based periodic task scheduling.
type CronScheduler struct {
	cron    *cron.Cron
	broker  taskEnqueuer
	logger  *slog.Logger
	entries []CronEntry
	mu      sync.Mutex
}

// NewCronScheduler creates a new cron scheduler.
func NewCronScheduler(broker taskEnqueuer, logger *slog.Logger) *CronScheduler {
	return &CronScheduler{
		cron: cron.New(cron.WithSeconds()),
		broker: broker,
		logger: logger,
	}
}

// Add registers a new cron job that creates tasks on the given schedule.
func (s *CronScheduler) Add(entry CronEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	_, err := s.cron.AddFunc(entry.Schedule, func() {
		builder := domain.NewTask(entry.TaskType, entry.Payload)
		if entry.Queue != "" {
			builder = builder.Queue(entry.Queue)
		}
		if entry.Priority > 0 {
			builder = builder.Priority(entry.Priority)
		}

		task, err := builder.Build()
		if err != nil {
			s.logger.Error("cron: failed to build task",
				slog.String("name", entry.Name),
				slog.Any("error", err),
			)
			return
		}

		if err := s.broker.Enqueue(context.Background(), task); err != nil {
			s.logger.Error("cron: failed to enqueue task",
				slog.String("name", entry.Name),
				slog.String("task_id", task.ID),
				slog.Any("error", err),
			)
			return
		}

		s.logger.Info("cron: task enqueued",
			slog.String("name", entry.Name),
			slog.String("task_id", task.ID),
			slog.String("task_type", entry.TaskType),
		)
	})
	if err != nil {
		return fmt.Errorf("add cron entry %q: %w", entry.Name, err)
	}

	s.entries = append(s.entries, entry)
	return nil
}

// Start begins running all registered cron jobs.
func (s *CronScheduler) Start() {
	s.logger.Info("cron scheduler starting",
		slog.Int("entries", len(s.entries)),
	)
	s.cron.Start()
}

// Shutdown stops the cron scheduler and waits for running jobs to finish.
func (s *CronScheduler) Shutdown(_ context.Context) error {
	ctx := s.cron.Stop()
	<-ctx.Done()
	s.logger.Info("cron scheduler stopped")
	return nil
}