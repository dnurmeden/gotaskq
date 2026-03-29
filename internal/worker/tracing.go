package worker

import (
	"context"

	"github.com/nurmeden/gotaskq/internal/domain"
	"github.com/nurmeden/gotaskq/internal/observability"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// WithTracing creates middleware that wraps task processing in an OTel span.
func WithTracing() Middleware {
	return func(next Handler) Handler {
		return func(ctx context.Context, task *domain.Task) error {
			tracer := observability.Tracer()

			ctx, span := tracer.Start(ctx, "process "+task.Type,
				trace.WithAttributes(
					attribute.String("task.id", task.ID),
					attribute.String("task.type", task.Type),
					attribute.String("task.queue", task.Queue),
					attribute.String("task.priority", task.Priority.String()),
					attribute.Int("task.retry_count", task.RetryCount),
				),
			)
			defer span.End()

			// Enrich context with task attrs for downstream logging.
			ctx = observability.WithTaskAttrs(ctx, task.ID, task.Type)

			err := next(ctx, task)
			if err != nil {
				span.RecordError(err)
				span.SetStatus(codes.Error, err.Error())
			} else {
				span.SetStatus(codes.Ok, "")
			}

			return err
		}
	}
}