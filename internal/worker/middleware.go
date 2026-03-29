package worker

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/nurmeden/gotaskq/internal/domain"
)

// Handler processes a task within a middleware chain.
type Handler func(ctx context.Context, task *domain.Task) error

// Middleware wraps a Handler to add cross-cutting behavior.
type Middleware func(Handler) Handler

// Chain composes multiple middleware into a single Middleware.
// Middleware are applied in the order provided: the first middleware
// in the list is the outermost wrapper.
func Chain(mws ...Middleware) Middleware {
	return func(h Handler) Handler {
		for i := len(mws) - 1; i >= 0; i-- {
			h = mws[i](h)
		}
		return h
	}
}

// WithLogging adds structured logging before and after task processing.
func WithLogging(log *slog.Logger) Middleware {
	return func(next Handler) Handler {
		return func(ctx context.Context, task *domain.Task) error {
			log.InfoContext(ctx, "task started",
				slog.String("task_id", task.ID),
				slog.String("task_type", task.Type),
			)

			start := time.Now()
			err := next(ctx, task)
			duration := time.Since(start)

			if err != nil {
				log.ErrorContext(ctx, "task failed",
					slog.String("task_id", task.ID),
					slog.String("task_type", task.Type),
					slog.Duration("duration", duration),
					slog.Any("error", err),
				)
			} else {
				log.InfoContext(ctx, "task completed",
					slog.String("task_id", task.ID),
					slog.String("task_type", task.Type),
					slog.Duration("duration", duration),
				)
			}

			return err
		}
	}
}

// WithRecovery catches panics during task processing and converts them to errors.
func WithRecovery() Middleware {
	return func(next Handler) Handler {
		return func(ctx context.Context, task *domain.Task) (err error) {
			defer func() {
				if r := recover(); r != nil {
					err = fmt.Errorf("panic in task %s (%s): %v", task.ID, task.Type, r)
				}
			}()
			return next(ctx, task)
		}
	}
}

// WithTimeout enforces a maximum processing duration per task.
// If the task already has a timeout set, it uses that value. Otherwise,
// the provided default is used.
func WithTimeout(defaultTimeout time.Duration) Middleware {
	return func(next Handler) Handler {
		return func(ctx context.Context, task *domain.Task) error {
			timeout := defaultTimeout
			if task.Timeout > 0 {
				timeout = task.Timeout
			}

			ctx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()

			return next(ctx, task)
		}
	}
}
