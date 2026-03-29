package broker

import (
	"context"

	"github.com/nurmeden/gotaskq/internal/domain"
	"github.com/nurmeden/gotaskq/internal/observability"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// TracedBroker wraps a domain.Broker and adds OpenTelemetry spans to each operation.
type TracedBroker struct {
	inner domain.Broker
}

// NewTracedBroker wraps the given broker with OTel tracing.
func NewTracedBroker(inner domain.Broker) *TracedBroker {
	return &TracedBroker{inner: inner}
}

// Enqueue traces the enqueue operation.
func (b *TracedBroker) Enqueue(ctx context.Context, task *domain.Task) error {
	tracer := observability.Tracer()
	ctx, span := tracer.Start(ctx, "broker.Enqueue",
		trace.WithAttributes(
			attribute.String("task.id", task.ID),
			attribute.String("task.type", task.Type),
			attribute.String("task.queue", task.Queue),
			attribute.String("task.priority", task.Priority.String()),
		),
	)
	defer span.End()

	err := b.inner.Enqueue(ctx, task)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	return err
}

// Dequeue traces the dequeue operation.
func (b *TracedBroker) Dequeue(ctx context.Context, queue string) (*domain.Task, error) {
	tracer := observability.Tracer()
	ctx, span := tracer.Start(ctx, "broker.Dequeue",
		trace.WithAttributes(
			attribute.String("queue", queue),
		),
	)
	defer span.End()

	task, err := b.inner.Dequeue(ctx, queue)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	} else if task != nil {
		span.SetAttributes(
			attribute.String("task.id", task.ID),
			attribute.String("task.type", task.Type),
		)
	}
	return task, err
}

// Ack traces the acknowledge operation.
func (b *TracedBroker) Ack(ctx context.Context, taskID string) error {
	tracer := observability.Tracer()
	ctx, span := tracer.Start(ctx, "broker.Ack",
		trace.WithAttributes(attribute.String("task.id", taskID)),
	)
	defer span.End()

	err := b.inner.Ack(ctx, taskID)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	return err
}

// Nack traces the nack operation.
func (b *TracedBroker) Nack(ctx context.Context, taskID string) error {
	tracer := observability.Tracer()
	ctx, span := tracer.Start(ctx, "broker.Nack",
		trace.WithAttributes(attribute.String("task.id", taskID)),
	)
	defer span.End()

	err := b.inner.Nack(ctx, taskID)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	return err
}

// Close delegates to the inner broker.
func (b *TracedBroker) Close() error {
	return b.inner.Close()
}
