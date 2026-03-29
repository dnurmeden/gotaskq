package usecase

import (
	"context"
	"log/slog"
	"testing"

	"github.com/nurmeden/gotaskq/internal/domain"
)

func TestRetryUseCase_Retry_Success(t *testing.T) {
	broker := &mockBroker{}
	storage := newMockStorage()
	logger := slog.Default()

	task := &domain.Task{
		ID:     "task-1",
		Type:   "send_email",
		Status: domain.TaskStatusFailed,
		Queue:  "default",
	}
	storage.tasks[task.ID] = task

	uc := NewRetryUseCase(broker, storage, logger)

	retried, err := uc.Retry(context.Background(), "task-1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if retried.Status != domain.TaskStatusRetrying {
		t.Errorf("got status %q, want %q", retried.Status, domain.TaskStatusRetrying)
	}
	if retried.RetryCount != 1 {
		t.Errorf("got retry count %d, want 1", retried.RetryCount)
	}
	if len(broker.enqueued) != 1 {
		t.Error("expected task to be re-enqueued")
	}
}

func TestRetryUseCase_Retry_DeadTask(t *testing.T) {
	broker := &mockBroker{}
	storage := newMockStorage()
	logger := slog.Default()

	task := &domain.Task{
		ID:     "task-2",
		Type:   "process_order",
		Status: domain.TaskStatusDead,
		Queue:  "default",
	}
	storage.tasks[task.ID] = task

	uc := NewRetryUseCase(broker, storage, logger)

	_, err := uc.Retry(context.Background(), "task-2")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestRetryUseCase_Retry_ActiveTask_Rejected(t *testing.T) {
	broker := &mockBroker{}
	storage := newMockStorage()
	logger := slog.Default()

	task := &domain.Task{
		ID:     "task-3",
		Type:   "test",
		Status: domain.TaskStatusActive,
	}
	storage.tasks[task.ID] = task

	uc := NewRetryUseCase(broker, storage, logger)

	_, err := uc.Retry(context.Background(), "task-3")
	if err == nil {
		t.Fatal("expected error when retrying active task")
	}
}

func TestRetryUseCase_Retry_NotFound(t *testing.T) {
	broker := &mockBroker{}
	storage := newMockStorage()
	logger := slog.Default()

	uc := NewRetryUseCase(broker, storage, logger)

	_, err := uc.Retry(context.Background(), "nonexistent")
	if err == nil {
		t.Fatal("expected error for nonexistent task")
	}
}