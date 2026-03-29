package domain

import (
	"errors"
	"testing"
)

func TestRetryExhaustedError_Error(t *testing.T) {
	err := &RetryExhaustedError{
		TaskID:   "task-123",
		TaskType: "send_email",
		Attempts: 3,
		LastErr:  errors.New("connection refused"),
	}

	msg := err.Error()
	if msg != "task task-123 (send_email) failed after 3 attempts: connection refused" {
		t.Errorf("unexpected error message: %s", msg)
	}
}

func TestRetryExhaustedError_Unwrap(t *testing.T) {
	inner := errors.New("timeout")
	err := &RetryExhaustedError{
		TaskID:   "task-1",
		TaskType: "test",
		Attempts: 1,
		LastErr:  inner,
	}

	if !errors.Is(err, inner) {
		t.Error("Unwrap should return the inner error")
	}
}

func TestRetryExhaustedError_ErrorsAs(t *testing.T) {
	err := &RetryExhaustedError{
		TaskID:   "task-1",
		TaskType: "test",
		Attempts: 5,
		LastErr:  errors.New("fail"),
	}

	var retryErr *RetryExhaustedError
	if !errors.As(err, &retryErr) {
		t.Fatal("errors.As should match RetryExhaustedError")
	}
	if retryErr.Attempts != 5 {
		t.Errorf("got attempts %d, want 5", retryErr.Attempts)
	}
}

func TestSentinelErrors_AreDistinct(t *testing.T) {
	sentinels := []error{
		ErrTaskNotFound,
		ErrQueueFull,
		ErrDuplicateTask,
		ErrHandlerNotFound,
		ErrQueueEmpty,
		ErrBrokerClosed,
	}

	for i, a := range sentinels {
		for j, b := range sentinels {
			if i != j && errors.Is(a, b) {
				t.Errorf("sentinel errors should be distinct: %v == %v", a, b)
			}
		}
	}
}