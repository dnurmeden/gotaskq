package observability

import (
	"context"
	"testing"
)

func TestNewLogger_DefaultLevel(t *testing.T) {
	logger := NewLogger(LogConfig{Level: "info", Format: "text"})
	if logger == nil {
		t.Fatal("logger should not be nil")
	}
}

func TestNewLogger_JSONFormat(t *testing.T) {
	logger := NewLogger(LogConfig{Level: "debug", Format: "json"})
	if logger == nil {
		t.Fatal("logger should not be nil")
	}
}

func TestWithTaskAttrs_RoundTrip(t *testing.T) {
	ctx := context.Background()
	ctx = WithTaskAttrs(ctx, "task-123", "send_email")

	attrs, ok := TaskAttrsFromContext(ctx)
	if !ok {
		t.Fatal("expected task attrs in context")
	}
	if attrs.TaskID != "task-123" {
		t.Errorf("got task_id %q, want %q", attrs.TaskID, "task-123")
	}
	if attrs.TaskType != "send_email" {
		t.Errorf("got task_type %q, want %q", attrs.TaskType, "send_email")
	}
}

func TestTaskAttrsFromContext_Missing(t *testing.T) {
	ctx := context.Background()
	_, ok := TaskAttrsFromContext(ctx)
	if ok {
		t.Error("expected no task attrs in empty context")
	}
}

func TestLogWithTask_EnrichesLogger(t *testing.T) {
	logger := NewLogger(LogConfig{Level: "info", Format: "text"})
	ctx := WithTaskAttrs(context.Background(), "task-1", "process_order")

	enriched := LogWithTask(logger, ctx)
	if enriched == nil {
		t.Fatal("enriched logger should not be nil")
	}
}

func TestLogWithTask_NoAttrs_ReturnsOriginal(t *testing.T) {
	logger := NewLogger(LogConfig{Level: "info", Format: "text"})
	ctx := context.Background()

	result := LogWithTask(logger, ctx)
	if result != logger {
		t.Error("should return original logger when no task attrs in context")
	}
}