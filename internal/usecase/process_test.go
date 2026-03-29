package usecase

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/nurmeden/gotaskq/internal/domain"
)

type mockResultStorage struct {
	results map[string]*domain.TaskResult
}

func newMockResultStorage() *mockResultStorage {
	return &mockResultStorage{results: make(map[string]*domain.TaskResult)}
}

func (m *mockResultStorage) SaveResult(_ context.Context, result *domain.TaskResult) error {
	m.results[result.TaskID] = result
	return nil
}

func TestProcessUseCase_RecordSuccess(t *testing.T) {
	tasks := newMockStorage()
	results := newMockResultStorage()
	logger := slog.Default()

	task := &domain.Task{ID: "task-1", Type: "test", Status: domain.TaskStatusActive}
	tasks.tasks[task.ID] = task

	uc := NewProcessUseCase(tasks, results, logger)

	if err := uc.RecordSuccess(context.Background(), task, 500*time.Millisecond); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if task.Status != domain.TaskStatusCompleted {
		t.Errorf("got status %q, want %q", task.Status, domain.TaskStatusCompleted)
	}
	if task.CompletedAt.IsZero() {
		t.Error("expected CompletedAt to be set")
	}

	result, ok := results.results["task-1"]
	if !ok {
		t.Fatal("expected result to be saved")
	}
	if result.Status != domain.TaskStatusCompleted {
		t.Errorf("result status = %q, want %q", result.Status, domain.TaskStatusCompleted)
	}
}

func TestProcessUseCase_RecordFailure(t *testing.T) {
	tasks := newMockStorage()
	results := newMockResultStorage()
	logger := slog.Default()

	task := &domain.Task{ID: "task-2", Type: "test", Status: domain.TaskStatusActive}
	tasks.tasks[task.ID] = task

	uc := NewProcessUseCase(tasks, results, logger)

	taskErr := errors.New("connection timeout")
	if err := uc.RecordFailure(context.Background(), task, taskErr, 1*time.Second); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if task.Status != domain.TaskStatusFailed {
		t.Errorf("got status %q, want %q", task.Status, domain.TaskStatusFailed)
	}
	if task.LastError != "connection timeout" {
		t.Errorf("got last error %q, want %q", task.LastError, "connection timeout")
	}

	result := results.results["task-2"]
	if result.Error != "connection timeout" {
		t.Errorf("result error = %q, want %q", result.Error, "connection timeout")
	}
}

func TestProcessUseCase_MarkDead(t *testing.T) {
	tasks := newMockStorage()
	results := newMockResultStorage()
	logger := slog.Default()

	task := &domain.Task{
		ID:         "task-3",
		Type:       "test",
		Status:     domain.TaskStatusFailed,
		RetryCount: 5,
	}
	tasks.tasks[task.ID] = task

	uc := NewProcessUseCase(tasks, results, logger)

	if err := uc.MarkDead(context.Background(), task, errors.New("max retries")); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if task.Status != domain.TaskStatusDead {
		t.Errorf("got status %q, want %q", task.Status, domain.TaskStatusDead)
	}
}