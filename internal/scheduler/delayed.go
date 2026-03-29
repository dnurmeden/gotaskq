package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/nurmeden/gotaskq/internal/domain"
	"github.com/redis/go-redis/v9"
)

// DelayedScanner polls Redis sorted sets for delayed tasks that are due.
type DelayedScanner struct {
	client   *redis.Client
	broker   taskEnqueuer
	logger   *slog.Logger
	queues   []string
	interval time.Duration
	closed   chan struct{}
}

// DelayedScannerOption configures the DelayedScanner.
type DelayedScannerOption func(*DelayedScanner)

// WithScanInterval sets how often the scanner checks for due tasks.
func WithScanInterval(d time.Duration) DelayedScannerOption {
	return func(s *DelayedScanner) { s.interval = d }
}

// WithQueues sets which queues to scan for delayed tasks.
func WithQueues(queues ...string) DelayedScannerOption {
	return func(s *DelayedScanner) { s.queues = queues }
}

// NewDelayedScanner creates a scanner for delayed tasks.
func NewDelayedScanner(client *redis.Client, broker taskEnqueuer, logger *slog.Logger, opts ...DelayedScannerOption) *DelayedScanner {
	s := &DelayedScanner{
		client:   client,
		broker:   broker,
		logger:   logger,
		queues:   []string{"default"},
		interval: 1 * time.Second,
		closed:   make(chan struct{}),
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// Start begins scanning for due delayed tasks.
func (s *DelayedScanner) Start(ctx context.Context) {
	s.logger.Info("delayed scanner starting",
		slog.Duration("interval", s.interval),
		slog.Any("queues", s.queues),
	)

	go s.run(ctx)
}

// Shutdown stops the delayed scanner.
func (s *DelayedScanner) Shutdown(_ context.Context) error {
	close(s.closed)
	s.logger.Info("delayed scanner stopped")
	return nil
}

func (s *DelayedScanner) run(ctx context.Context) {
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.closed:
			return
		case <-ticker.C:
			s.scanAll(ctx)
		}
	}
}

func (s *DelayedScanner) scanAll(ctx context.Context) {
	for _, queue := range s.queues {
		if err := s.scanQueue(ctx, queue); err != nil {
			s.logger.ErrorContext(ctx, "delayed scan failed",
				slog.String("queue", queue),
				slog.Any("error", err),
			)
		}
	}
}

func (s *DelayedScanner) scanQueue(ctx context.Context, queue string) error {
	key := fmt.Sprintf("gotaskq:delayed:%s", queue)
	now := float64(time.Now().UnixMilli())

	// Get all tasks that are due (score <= now).
	results, err := s.client.ZRangeByScore(ctx, key, &redis.ZRangeBy{
		Min: "-inf",
		Max: fmt.Sprintf("%f", now),
	}).Result()
	if err != nil {
		return fmt.Errorf("zrangebyscore %s: %w", key, err)
	}

	for _, data := range results {
		var task domain.Task
		if err := json.Unmarshal([]byte(data), &task); err != nil {
			s.logger.Error("delayed: unmarshal failed", slog.Any("error", err))
			continue
		}

		// Reset delay so the task gets enqueued immediately.
		task.Delay = 0
		task.Status = domain.TaskStatusPending

		if err := s.broker.Enqueue(ctx, &task); err != nil {
			s.logger.Error("delayed: enqueue failed",
				slog.String("task_id", task.ID),
				slog.Any("error", err),
			)
			continue
		}

		// Remove from delayed set.
		if err := s.client.ZRem(ctx, key, data).Err(); err != nil {
			s.logger.Error("delayed: zrem failed",
				slog.String("task_id", task.ID),
				slog.Any("error", err),
			)
		}

		s.logger.Info("delayed task promoted",
			slog.String("task_id", task.ID),
			slog.String("task_type", task.Type),
		)
	}

	return nil
}