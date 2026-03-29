package usecase

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/nurmeden/gotaskq/internal/domain"
)

type mockBroker struct {
	enqueued []*domain.Task
	err      error
}

func (m *mockBroker) Enqueue(_ context.Context, task *domain.Task) error {
	if m.err != nil {
		return m.err
	}
	m.enqueued = append(m.enqueued, task)
	return nil
}

type mockStorage struct {
	tasks   map[string]*domain.Task
	saveErr error
}

func newMockStorage() *mockStorage {
	return &mockStorage{tasks: make(map[string]*domain.Task)}
}

func (m *mockStorage) SaveTask(_ context.Context, task *domain.Task) error {
	if m.saveErr != nil {
		return m.saveErr
	}
	m.tasks[task.ID] = task
	return nil
}

func (m *mockStorage) GetTask(_ context.Context, id string) (*domain.Task, error) {
	task, ok := m.tasks[id]
	if !ok {
		return nil, domain.ErrTaskNotFound
	}
	return task, nil
}

func TestEnqueueUseCase_Execute_Success(t *testing.T) {
	broker := &mockBroker{}
	storage := newMockStorage()
	logger := slog.Default()

	uc := NewEnqueueUseCase(broker, storage, logger)

	task, err := domain.NewTask("send_email", map[string]string{"to": "user@test.com"}).
		Priority(domain.PriorityHigh).
		Build()
	if err != nil {
		t.Fatalf("build task: %v", err)
	}

	if err := uc.Execute(context.Background(), task); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(broker.enqueued) != 1 {
		t.Fatalf("expected 1 enqueued task, got %d", len(broker.enqueued))
	}
	if broker.enqueued[0].ID != task.ID {
		t.Errorf("enqueued wrong task")
	}
	if _, ok := storage.tasks[task.ID]; !ok {
		t.Error("task not saved to storage")
	}
}

func TestEnqueueUseCase_Execute_EmptyType(t *testing.T) {
	broker := &mockBroker{}
	storage := newMockStorage()
	logger := slog.Default()

	uc := NewEnqueueUseCase(broker, storage, logger)

	task := &domain.Task{ID: "test-1"}
	err := uc.Execute(context.Background(), task)
	if err == nil {
		t.Fatal("expected error for empty task type")
	}
}

func TestEnqueueUseCase_Execute_BrokerError(t *testing.T) {
	broker := &mockBroker{err: errors.New("connection refused")}
	storage := newMockStorage()
	logger := slog.Default()

	uc := NewEnqueueUseCase(broker, storage, logger)

	task := &domain.Task{ID: "test-1", Type: "test"}
	err := uc.Execute(context.Background(), task)
	if err == nil {
		t.Fatal("expected broker error")
	}
}

func TestEnqueueUseCase_Execute_StorageError(t *testing.T) {
	broker := &mockBroker{}
	storage := newMockStorage()
	storage.saveErr = errors.New("db down")
	logger := slog.Default()

	uc := NewEnqueueUseCase(broker, storage, logger)

	task := &domain.Task{ID: "test-1", Type: "test"}
	err := uc.Execute(context.Background(), task)
	if err == nil {
		t.Fatal("expected storage error")
	}
	if len(broker.enqueued) > 0 {
		t.Error("should not enqueue if storage fails")
	}
}