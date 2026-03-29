package observability

import (
	"context"
	"log/slog"
	"os"
)

// LogConfig holds logging configuration.
type LogConfig struct {
	Level  string // "debug", "info", "warn", "error"
	Format string // "json" or "text"
}

// NewLogger creates a configured slog.Logger.
func NewLogger(cfg LogConfig) *slog.Logger {
	level := parseLevel(cfg.Level)
	opts := &slog.HandlerOptions{Level: level}

	var handler slog.Handler
	if cfg.Format == "json" {
		handler = slog.NewJSONHandler(os.Stdout, opts)
	} else {
		handler = slog.NewTextHandler(os.Stdout, opts)
	}

	return slog.New(handler)
}

func parseLevel(s string) slog.Level {
	switch s {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

type contextKey string

const taskContextKey contextKey = "task_attrs"

// TaskAttrs holds task-specific attributes for log enrichment.
type TaskAttrs struct {
	TaskID   string
	TaskType string
}

// WithTaskAttrs returns a context enriched with task attributes for logging.
func WithTaskAttrs(ctx context.Context, taskID, taskType string) context.Context {
	return context.WithValue(ctx, taskContextKey, TaskAttrs{
		TaskID:   taskID,
		TaskType: taskType,
	})
}

// TaskAttrsFromContext extracts task attributes from the context.
func TaskAttrsFromContext(ctx context.Context) (TaskAttrs, bool) {
	attrs, ok := ctx.Value(taskContextKey).(TaskAttrs)
	return attrs, ok
}

// LogWithTask returns a logger enriched with task_id and task_type fields
// extracted from context.
func LogWithTask(logger *slog.Logger, ctx context.Context) *slog.Logger {
	attrs, ok := TaskAttrsFromContext(ctx)
	if !ok {
		return logger
	}
	return logger.With(
		slog.String("task_id", attrs.TaskID),
		slog.String("task_type", attrs.TaskType),
	)
}