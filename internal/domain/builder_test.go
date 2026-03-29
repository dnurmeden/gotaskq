package domain

import (
	"testing"
	"time"
)

func TestNewTask_Build_Success(t *testing.T) {
	type payload struct {
		Email string `json:"email"`
	}

	task, err := NewTask("send_email", payload{Email: "test@example.com"}).
		Priority(PriorityCritical).
		MaxRetries(3).
		Timeout(30 * time.Second).
		Queue("critical").
		Build()

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if task.Type != "send_email" {
		t.Errorf("got type %q, want %q", task.Type, "send_email")
	}
	if task.Priority != PriorityCritical {
		t.Errorf("got priority %v, want %v", task.Priority, PriorityCritical)
	}
	if task.MaxRetries != 3 {
		t.Errorf("got max retries %d, want 3", task.MaxRetries)
	}
	if task.Timeout != 30*time.Second {
		t.Errorf("got timeout %v, want 30s", task.Timeout)
	}
	if task.Queue != "critical" {
		t.Errorf("got queue %q, want %q", task.Queue, "critical")
	}
	if task.ID == "" {
		t.Error("expected non-empty task ID")
	}
	if task.Status != TaskStatusPending {
		t.Errorf("got status %q, want %q", task.Status, TaskStatusPending)
	}
}

func TestNewTask_Build_EmptyType(t *testing.T) {
	_, err := NewTask("", nil).Build()
	if err == nil {
		t.Fatal("expected error for empty task type")
	}
}

func TestNewTask_Build_ValidationErrors(t *testing.T) {
	tests := []struct {
		name    string
		builder *TaskBuilder
	}{
		{
			name:    "negative max retries",
			builder: NewTask("test", nil).MaxRetries(-1),
		},
		{
			name:    "zero timeout",
			builder: NewTask("test", nil).Timeout(0),
		},
		{
			name:    "negative delay",
			builder: NewTask("test", nil).Delay(-1 * time.Second),
		},
		{
			name:    "empty queue name",
			builder: NewTask("test", nil).Queue(""),
		},
		{
			name:    "zero uniqueness window",
			builder: NewTask("test", nil).Unique(0),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := tt.builder.Build()
			if err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

func TestNewTask_WithDelay_SetsScheduledStatus(t *testing.T) {
	task, err := NewTask("test", nil).
		Delay(1 * time.Hour).
		Build()

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if task.Status != TaskStatusScheduled {
		t.Errorf("got status %q, want %q", task.Status, TaskStatusScheduled)
	}
	if task.ScheduledAt.IsZero() {
		t.Error("expected non-zero ScheduledAt")
	}
}

func TestNewTask_DefaultValues(t *testing.T) {
	task, err := NewTask("test", nil).Build()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if task.Queue != "default" {
		t.Errorf("got queue %q, want %q", task.Queue, "default")
	}
	if task.Priority != PriorityDefault {
		t.Errorf("got priority %v, want %v", task.Priority, PriorityDefault)
	}
}

func TestPriority_String(t *testing.T) {
	tests := []struct {
		priority Priority
		want     string
	}{
		{PriorityLow, "low"},
		{PriorityDefault, "default"},
		{PriorityHigh, "high"},
		{PriorityCritical, "critical"},
		{Priority(99), "unknown"},
	}

	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			if got := tt.priority.String(); got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}
