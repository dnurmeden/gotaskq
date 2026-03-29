// Package storage provides persistent storage implementations for the task queue.
package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/nurmeden/gotaskq/internal/domain"

	_ "github.com/lib/pq"
)

// PostgresStorage implements domain.Storage using PostgreSQL.
type PostgresStorage struct {
	db     *sql.DB
	logger *slog.Logger
}

// PostgresOption configures the PostgresStorage.
type PostgresOption func(*PostgresStorage)

// WithStorageLogger sets the structured logger.
func WithStorageLogger(l *slog.Logger) PostgresOption {
	return func(s *PostgresStorage) { s.logger = l }
}

// NewPostgresStorage creates a new PostgreSQL-backed storage.
func NewPostgresStorage(db *sql.DB, opts ...PostgresOption) *PostgresStorage {
	s := &PostgresStorage{
		db:     db,
		logger: slog.Default(),
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// SaveTask persists a task to PostgreSQL using upsert.
func (s *PostgresStorage) SaveTask(ctx context.Context, task *domain.Task) error {
	query := `
		INSERT INTO tasks (
			id, type, payload, queue, priority, status,
			max_retries, retry_count, timeout_ms, delay_ms, unique_for_ms,
			last_error, created_at, updated_at, scheduled_at, completed_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
		ON CONFLICT (id) DO UPDATE SET
			status = EXCLUDED.status,
			retry_count = EXCLUDED.retry_count,
			last_error = EXCLUDED.last_error,
			updated_at = EXCLUDED.updated_at,
			completed_at = EXCLUDED.completed_at`

	var scheduledAt, completedAt *time.Time
	if !task.ScheduledAt.IsZero() {
		scheduledAt = &task.ScheduledAt
	}
	if !task.CompletedAt.IsZero() {
		completedAt = &task.CompletedAt
	}

	_, err := s.db.ExecContext(ctx, query,
		task.ID, task.Type, task.Payload, task.Queue,
		int(task.Priority), string(task.Status),
		task.MaxRetries, task.RetryCount,
		task.Timeout.Milliseconds(), task.Delay.Milliseconds(), task.UniqueFor.Milliseconds(),
		task.LastError, task.CreatedAt, task.UpdatedAt,
		scheduledAt, completedAt,
	)
	if err != nil {
		return fmt.Errorf("save task %s: %w", task.ID, err)
	}

	return nil
}

// GetTask retrieves a task by ID from PostgreSQL.
func (s *PostgresStorage) GetTask(ctx context.Context, id string) (*domain.Task, error) {
	query := `
		SELECT id, type, payload, queue, priority, status,
			max_retries, retry_count, timeout_ms, delay_ms, unique_for_ms,
			last_error, created_at, updated_at, scheduled_at, completed_at
		FROM tasks WHERE id = $1`

	var task domain.Task
	var priority int
	var status string
	var timeoutMs, delayMs, uniqueForMs int64
	var scheduledAt, completedAt sql.NullTime

	err := s.db.QueryRowContext(ctx, query, id).Scan(
		&task.ID, &task.Type, &task.Payload, &task.Queue,
		&priority, &status,
		&task.MaxRetries, &task.RetryCount,
		&timeoutMs, &delayMs, &uniqueForMs,
		&task.LastError, &task.CreatedAt, &task.UpdatedAt,
		&scheduledAt, &completedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, domain.ErrTaskNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get task %s: %w", id, err)
	}

	task.Priority = domain.Priority(priority)
	task.Status = domain.TaskStatus(status)
	task.Timeout = time.Duration(timeoutMs) * time.Millisecond
	task.Delay = time.Duration(delayMs) * time.Millisecond
	task.UniqueFor = time.Duration(uniqueForMs) * time.Millisecond
	if scheduledAt.Valid {
		task.ScheduledAt = scheduledAt.Time
	}
	if completedAt.Valid {
		task.CompletedAt = completedAt.Time
	}

	return &task, nil
}

// SaveResult persists a task result to PostgreSQL.
func (s *PostgresStorage) SaveResult(ctx context.Context, result *domain.TaskResult) error {
	query := `
		INSERT INTO task_results (task_id, status, output, error, duration_ms, created_at)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (task_id) DO UPDATE SET
			status = EXCLUDED.status,
			output = EXCLUDED.output,
			error = EXCLUDED.error,
			duration_ms = EXCLUDED.duration_ms,
			created_at = EXCLUDED.created_at`

	_, err := s.db.ExecContext(ctx, query,
		result.TaskID, string(result.Status), result.Output,
		result.Error, result.Duration.Milliseconds(), result.CreatedAt,
	)
	if err != nil {
		return fmt.Errorf("save result for task %s: %w", result.TaskID, err)
	}

	return nil
}

// GetResult retrieves the result for a given task ID.
func (s *PostgresStorage) GetResult(ctx context.Context, taskID string) (*domain.TaskResult, error) {
	query := `
		SELECT task_id, status, output, error, duration_ms, created_at
		FROM task_results WHERE task_id = $1`

	var result domain.TaskResult
	var status string
	var durationMs int64

	err := s.db.QueryRowContext(ctx, query, taskID).Scan(
		&result.TaskID, &status, &result.Output,
		&result.Error, &durationMs, &result.CreatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, domain.ErrTaskNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get result for task %s: %w", taskID, err)
	}

	result.Status = domain.TaskStatus(status)
	result.Duration = time.Duration(durationMs) * time.Millisecond

	return &result, nil
}

// ListTasks retrieves tasks with optional filtering and cursor-based pagination.
func (s *PostgresStorage) ListTasks(ctx context.Context, queue, taskType string, status domain.TaskStatus, cursor string, limit int) ([]*domain.Task, string, error) {
	if limit <= 0 {
		limit = 50
	}

	query := `
		SELECT id, type, payload, queue, priority, status,
			max_retries, retry_count, timeout_ms, delay_ms, unique_for_ms,
			last_error, created_at, updated_at, scheduled_at, completed_at
		FROM tasks
		WHERE ($1 = '' OR queue = $1)
		  AND ($2 = '' OR type = $2)
		  AND ($3 = '' OR status = $3)
		  AND ($4 = '' OR id > $4)
		ORDER BY id ASC
		LIMIT $5`

	rows, err := s.db.QueryContext(ctx, query,
		queue, taskType, string(status), cursor, limit+1,
	)
	if err != nil {
		return nil, "", fmt.Errorf("list tasks: %w", err)
	}
	defer rows.Close()

	var tasks []*domain.Task
	for rows.Next() {
		var task domain.Task
		var priority int
		var statusStr string
		var timeoutMs, delayMs, uniqueForMs int64
		var scheduledAt, completedAt sql.NullTime

		if err := rows.Scan(
			&task.ID, &task.Type, &task.Payload, &task.Queue,
			&priority, &statusStr,
			&task.MaxRetries, &task.RetryCount,
			&timeoutMs, &delayMs, &uniqueForMs,
			&task.LastError, &task.CreatedAt, &task.UpdatedAt,
			&scheduledAt, &completedAt,
		); err != nil {
			return nil, "", fmt.Errorf("list tasks: scan: %w", err)
		}

		task.Priority = domain.Priority(priority)
		task.Status = domain.TaskStatus(statusStr)
		task.Timeout = time.Duration(timeoutMs) * time.Millisecond
		task.Delay = time.Duration(delayMs) * time.Millisecond
		task.UniqueFor = time.Duration(uniqueForMs) * time.Millisecond
		if scheduledAt.Valid {
			task.ScheduledAt = scheduledAt.Time
		}
		if completedAt.Valid {
			task.CompletedAt = completedAt.Time
		}

		tasks = append(tasks, &task)
	}
	if err := rows.Err(); err != nil {
		return nil, "", fmt.Errorf("list tasks: rows: %w", err)
	}

	var nextCursor string
	if len(tasks) > limit {
		nextCursor = tasks[limit].ID
		tasks = tasks[:limit]
	}

	return tasks, nextCursor, nil
}

// Close releases the database connection pool.
func (s *PostgresStorage) Close() error {
	return s.db.Close()
}

// Shutdown implements lifecycle.Shutdowner for graceful shutdown orchestration.
func (s *PostgresStorage) Shutdown(_ context.Context) error {
	return s.Close()
}