// Package broker provides message broker implementations for the task queue.
package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/nurmeden/gotaskq/internal/domain"
	"github.com/redis/go-redis/v9"
)

// RedisBroker implements domain.Broker using Redis as the backing store.
// It uses separate Redis lists per priority level for weighted dequeue
// and a processing set for at-least-once delivery via BRPOPLPUSH.
type RedisBroker struct {
	client *redis.Client
	logger *slog.Logger

	visibilityTimeout time.Duration
	closed            chan struct{}
	wg                sync.WaitGroup
}

// RedisBrokerOption configures the RedisBroker.
type RedisBrokerOption func(*RedisBroker)

// WithVisibilityTimeout sets the duration after which an unacknowledged task
// is considered failed and can be re-processed.
func WithVisibilityTimeout(d time.Duration) RedisBrokerOption {
	return func(b *RedisBroker) { b.visibilityTimeout = d }
}

// WithLogger sets the structured logger for the broker.
func WithLogger(l *slog.Logger) RedisBrokerOption {
	return func(b *RedisBroker) { b.logger = l }
}

// NewRedisBroker creates a new Redis-backed broker.
func NewRedisBroker(client *redis.Client, opts ...RedisBrokerOption) *RedisBroker {
	b := &RedisBroker{
		client:            client,
		logger:            slog.Default(),
		visibilityTimeout: 30 * time.Second,
		closed:            make(chan struct{}),
	}
	for _, opt := range opts {
		opt(b)
	}
	return b
}

// queueKey returns the Redis key for a queue at a given priority level.
func queueKey(queue string, priority domain.Priority) string {
	return fmt.Sprintf("gotaskq:queue:%s:priority:%d", queue, priority)
}

// processingKey returns the Redis key for the in-flight processing set.
func processingKey(queue string) string {
	return fmt.Sprintf("gotaskq:processing:%s", queue)
}

// taskKey returns the Redis key for storing task metadata.
func taskKey(taskID string) string {
	return fmt.Sprintf("gotaskq:task:%s", taskID)
}

// uniqueKey returns the Redis key for task deduplication.
func uniqueKey(taskType string, payload []byte) string {
	return fmt.Sprintf("gotaskq:unique:%s:%x", taskType, payload)
}

// Enqueue adds a task to the queue respecting priority and deduplication.
func (b *RedisBroker) Enqueue(ctx context.Context, task *domain.Task) error {
	select {
	case <-b.closed:
		return domain.ErrBrokerClosed
	default:
	}

	data, err := json.Marshal(task)
	if err != nil {
		return fmt.Errorf("marshal task: %w", err)
	}

	// Handle uniqueness constraint.
	if task.UniqueFor > 0 {
		key := uniqueKey(task.Type, task.Payload)
		set, err := b.client.SetNX(ctx, key, task.ID, task.UniqueFor).Result()
		if err != nil {
			return fmt.Errorf("check uniqueness: %w", err)
		}
		if !set {
			return domain.ErrDuplicateTask
		}
	}

	// Handle delayed tasks via sorted set.
	if task.Delay > 0 {
		score := float64(task.ScheduledAt.UnixMilli())
		delayedKey := fmt.Sprintf("gotaskq:delayed:%s", task.Queue)
		if err := b.client.ZAdd(ctx, delayedKey, redis.Z{
			Score:  score,
			Member: data,
		}).Err(); err != nil {
			return fmt.Errorf("enqueue delayed task: %w", err)
		}
		return nil
	}

	// Store task metadata and push to priority queue.
	pipe := b.client.Pipeline()
	pipe.Set(ctx, taskKey(task.ID), data, 0)
	pipe.LPush(ctx, queueKey(task.Queue, task.Priority), data)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("enqueue task: %w", err)
	}

	b.logger.DebugContext(ctx, "task enqueued",
		slog.String("task_id", task.ID),
		slog.String("task_type", task.Type),
		slog.String("queue", task.Queue),
		slog.String("priority", task.Priority.String()),
	)

	return nil
}

// priorities defines the dequeue order — highest priority first.
var priorities = []domain.Priority{
	domain.PriorityCritical,
	domain.PriorityHigh,
	domain.PriorityDefault,
	domain.PriorityLow,
}

// Dequeue retrieves the next task from the queue, checking priority levels
// from highest to lowest. It blocks until a task is available or the
// context is cancelled.
func (b *RedisBroker) Dequeue(ctx context.Context, queue string) (*domain.Task, error) {
	select {
	case <-b.closed:
		return nil, domain.ErrBrokerClosed
	default:
	}

	procKey := processingKey(queue)

	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-b.closed:
			return nil, domain.ErrBrokerClosed
		default:
		}

		// Try each priority level from highest to lowest.
		for _, p := range priorities {
			key := queueKey(queue, p)

			result, err := b.client.RPopLPush(ctx, key, procKey).Result()
			if err == redis.Nil {
				continue
			}
			if err != nil {
				return nil, fmt.Errorf("dequeue from %s: %w", key, err)
			}

			var task domain.Task
			if err := json.Unmarshal([]byte(result), &task); err != nil {
				return nil, fmt.Errorf("unmarshal task: %w", err)
			}

			task.Status = domain.TaskStatusActive
			task.UpdatedAt = time.Now()

			b.logger.DebugContext(ctx, "task dequeued",
				slog.String("task_id", task.ID),
				slog.String("task_type", task.Type),
				slog.String("priority", task.Priority.String()),
			)

			return &task, nil
		}

		// No tasks available, wait briefly before retrying.
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-b.closed:
			return nil, domain.ErrBrokerClosed
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// Ack acknowledges successful processing by removing the task from
// the processing set.
func (b *RedisBroker) Ack(ctx context.Context, taskID string) error {
	task, err := b.getTask(ctx, taskID)
	if err != nil {
		return err
	}

	data, err := json.Marshal(task)
	if err != nil {
		return fmt.Errorf("marshal task for ack: %w", err)
	}

	procKey := processingKey(task.Queue)
	pipe := b.client.Pipeline()
	pipe.LRem(ctx, procKey, 1, data)
	pipe.Del(ctx, taskKey(taskID))
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("ack task: %w", err)
	}

	b.logger.DebugContext(ctx, "task acknowledged",
		slog.String("task_id", taskID),
	)

	return nil
}

// Nack signals failed processing. The task is removed from the processing set.
// The caller (worker/retry logic) is responsible for re-enqueueing if needed.
func (b *RedisBroker) Nack(ctx context.Context, taskID string) error {
	task, err := b.getTask(ctx, taskID)
	if err != nil {
		return err
	}

	data, err := json.Marshal(task)
	if err != nil {
		return fmt.Errorf("marshal task for nack: %w", err)
	}

	procKey := processingKey(task.Queue)
	if err := b.client.LRem(ctx, procKey, 1, data).Err(); err != nil {
		return fmt.Errorf("nack task: %w", err)
	}

	b.logger.DebugContext(ctx, "task nacked",
		slog.String("task_id", taskID),
	)

	return nil
}

// Close shuts down the broker and releases resources.
func (b *RedisBroker) Close() error {
	close(b.closed)
	b.wg.Wait()
	return nil
}

// Shutdown implements lifecycle.Shutdowner for graceful shutdown orchestration.
func (b *RedisBroker) Shutdown(_ context.Context) error {
	return b.Close()
}

// getTask retrieves task metadata from Redis.
func (b *RedisBroker) getTask(ctx context.Context, taskID string) (*domain.Task, error) {
	data, err := b.client.Get(ctx, taskKey(taskID)).Bytes()
	if err == redis.Nil {
		return nil, domain.ErrTaskNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get task %s: %w", taskID, err)
	}

	var task domain.Task
	if err := json.Unmarshal(data, &task); err != nil {
		return nil, fmt.Errorf("unmarshal task %s: %w", taskID, err)
	}

	return &task, nil
}