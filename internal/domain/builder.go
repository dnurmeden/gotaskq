package domain

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// TaskBuilder provides a fluent API for constructing tasks with validation.
type TaskBuilder struct {
	task Task
	errs []error
}

// NewTask creates a new TaskBuilder for the given task type and payload.
// The payload is serialized to JSON. Use Build() to finalize and validate.
func NewTask(taskType string, payload any) *TaskBuilder {
	b := &TaskBuilder{
		task: Task{
			ID:        generateID(),
			Type:      taskType,
			Queue:     "default",
			Priority:  PriorityDefault,
			Status:    TaskStatusPending,
			CreatedAt: time.Now(),
			UpdatedAt: time.Now(),
		},
	}

	if payload != nil {
		data, err := json.Marshal(payload)
		if err != nil {
			b.errs = append(b.errs, fmt.Errorf("marshal payload: %w", err))
		}
		b.task.Payload = data
	}

	return b
}

// Priority sets the task's priority level.
func (b *TaskBuilder) Priority(p Priority) *TaskBuilder {
	b.task.Priority = p
	return b
}

// MaxRetries sets the maximum number of retry attempts.
func (b *TaskBuilder) MaxRetries(n int) *TaskBuilder {
	if n < 0 {
		b.errs = append(b.errs, errors.New("max retries must be non-negative"))
	}
	b.task.MaxRetries = n
	return b
}

// Timeout sets the maximum duration for processing this task.
func (b *TaskBuilder) Timeout(d time.Duration) *TaskBuilder {
	if d <= 0 {
		b.errs = append(b.errs, errors.New("timeout must be positive"))
	}
	b.task.Timeout = d
	return b
}

// Delay postpones the task execution by the specified duration.
func (b *TaskBuilder) Delay(d time.Duration) *TaskBuilder {
	if d < 0 {
		b.errs = append(b.errs, errors.New("delay must be non-negative"))
	}
	b.task.Delay = d
	if d > 0 {
		b.task.Status = TaskStatusScheduled
		b.task.ScheduledAt = time.Now().Add(d)
	}
	return b
}

// Queue sets the target queue name.
func (b *TaskBuilder) Queue(name string) *TaskBuilder {
	if name == "" {
		b.errs = append(b.errs, errors.New("queue name must not be empty"))
	}
	b.task.Queue = name
	return b
}

// Unique sets a deduplication window. Tasks with the same type and payload
// will be rejected if submitted within this duration.
func (b *TaskBuilder) Unique(d time.Duration) *TaskBuilder {
	if d <= 0 {
		b.errs = append(b.errs, errors.New("uniqueness window must be positive"))
	}
	b.task.UniqueFor = d
	return b
}

// Build validates the task configuration and returns the constructed task.
// Returns an error if any validation failures were accumulated.
func (b *TaskBuilder) Build() (*Task, error) {
	if b.task.Type == "" {
		b.errs = append(b.errs, errors.New("task type is required"))
	}
	if len(b.errs) > 0 {
		return nil, fmt.Errorf("invalid task: %w", errors.Join(b.errs...))
	}
	return &b.task, nil
}

// GenerateID produces a random UUID v4 string without external dependencies.
func GenerateID() string {
	return generateID()
}

// generateID produces a random UUID v4 string.
func generateID() string {
	var uuid [16]byte
	_, _ = rand.Read(uuid[:])
	uuid[6] = (uuid[6] & 0x0f) | 0x40 // version 4
	uuid[8] = (uuid[8] & 0x3f) | 0x80 // variant 2
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		uuid[0:4], uuid[4:6], uuid[6:8], uuid[8:10], uuid[10:16])
}