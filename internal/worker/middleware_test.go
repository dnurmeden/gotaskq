package worker

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/nurmeden/gotaskq/internal/domain"
)

func TestChain_AppliesInOrder(t *testing.T) {
	var order []string

	mw := func(name string) Middleware {
		return func(next Handler) Handler {
			return func(ctx context.Context, task *domain.Task) error {
				order = append(order, name+":before")
				err := next(ctx, task)
				order = append(order, name+":after")
				return err
			}
		}
	}

	handler := Chain(mw("first"), mw("second"), mw("third"))(
		func(ctx context.Context, task *domain.Task) error {
			order = append(order, "handler")
			return nil
		},
	)

	task := &domain.Task{ID: "1", Type: "test"}
	if err := handler(context.Background(), task); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expected := []string{
		"first:before", "second:before", "third:before",
		"handler",
		"third:after", "second:after", "first:after",
	}

	if len(order) != len(expected) {
		t.Fatalf("got %v, want %v", order, expected)
	}
	for i := range expected {
		if order[i] != expected[i] {
			t.Errorf("position %d: got %q, want %q", i, order[i], expected[i])
		}
	}
}

func TestWithLogging_LogsStartAndCompletion(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))

	handler := WithLogging(logger)(func(ctx context.Context, task *domain.Task) error {
		return nil
	})

	task := &domain.Task{ID: "task-1", Type: "test_type"}
	if err := handler(context.Background(), task); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	output := buf.String()
	if !strings.Contains(output, "task started") {
		t.Error("expected 'task started' log entry")
	}
	if !strings.Contains(output, "task completed") {
		t.Error("expected 'task completed' log entry")
	}
	if !strings.Contains(output, "task-1") {
		t.Error("expected task_id in log output")
	}
}

func TestWithLogging_LogsError(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))

	handler := WithLogging(logger)(func(ctx context.Context, task *domain.Task) error {
		return errors.New("processing error")
	})

	task := &domain.Task{ID: "task-2", Type: "test_type"}
	_ = handler(context.Background(), task)

	output := buf.String()
	if !strings.Contains(output, "task failed") {
		t.Error("expected 'task failed' log entry")
	}
}

func TestWithRecovery_CatchesPanic(t *testing.T) {
	handler := WithRecovery()(func(ctx context.Context, task *domain.Task) error {
		panic("unexpected panic")
	})

	task := &domain.Task{ID: "task-3", Type: "panicking"}
	err := handler(context.Background(), task)

	if err == nil {
		t.Fatal("expected error from recovered panic")
	}
	if !strings.Contains(err.Error(), "panic") {
		t.Errorf("error should mention panic, got: %v", err)
	}
}

func TestWithTimeout_CancelsSlowTasks(t *testing.T) {
	handler := WithTimeout(50 * time.Millisecond)(func(ctx context.Context, task *domain.Task) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
			return nil
		}
	})

	task := &domain.Task{ID: "task-4", Type: "slow"}
	err := handler(context.Background(), task)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("got error %v, want DeadlineExceeded", err)
	}
}

func TestWithTimeout_UsesTaskTimeout(t *testing.T) {
	handler := WithTimeout(5 * time.Second)(func(ctx context.Context, task *domain.Task) error {
		deadline, ok := ctx.Deadline()
		if !ok {
			return errors.New("no deadline set")
		}
		remaining := time.Until(deadline)
		if remaining > 100*time.Millisecond {
			return errors.New("expected task-level timeout to be used")
		}
		return nil
	})

	task := &domain.Task{ID: "task-5", Type: "custom_timeout", Timeout: 50 * time.Millisecond}
	if err := handler(context.Background(), task); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}