package worker

import (
	"errors"
	"testing"
	"time"
)

func TestCircuitBreaker_ClosedState_PassesThrough(t *testing.T) {
	cb := NewCircuitBreaker(DefaultCircuitBreakerConfig())

	err := cb.Execute(func() error { return nil })
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cb.State() != CircuitClosed {
		t.Errorf("got state %v, want closed", cb.State())
	}
}

func TestCircuitBreaker_OpensAfterMaxFailures(t *testing.T) {
	cfg := CircuitBreakerConfig{
		MaxFailures:  3,
		ResetTimeout: 1 * time.Minute,
	}
	cb := NewCircuitBreaker(cfg)

	testErr := errors.New("handler error")

	for range 3 {
		_ = cb.Execute(func() error { return testErr })
	}

	if cb.State() != CircuitOpen {
		t.Errorf("got state %v, want open", cb.State())
	}

	// Next call should be rejected.
	err := cb.Execute(func() error { return nil })
	if !errors.Is(err, ErrCircuitOpen) {
		t.Errorf("got error %v, want ErrCircuitOpen", err)
	}
}

func TestCircuitBreaker_TransitionsToHalfOpen(t *testing.T) {
	cfg := CircuitBreakerConfig{
		MaxFailures:  1,
		ResetTimeout: 1 * time.Millisecond,
	}
	cb := NewCircuitBreaker(cfg)

	_ = cb.Execute(func() error { return errors.New("fail") })
	if cb.State() != CircuitOpen {
		t.Fatalf("got state %v, want open", cb.State())
	}

	time.Sleep(5 * time.Millisecond)

	// Should transition to half-open and allow one request.
	err := cb.Execute(func() error { return nil })
	if err != nil {
		t.Fatalf("unexpected error in half-open: %v", err)
	}
	if cb.State() != CircuitClosed {
		t.Errorf("got state %v, want closed after successful half-open", cb.State())
	}
}

func TestCircuitBreaker_HalfOpenFailureReopens(t *testing.T) {
	cfg := CircuitBreakerConfig{
		MaxFailures:  1,
		ResetTimeout: 1 * time.Millisecond,
	}
	cb := NewCircuitBreaker(cfg)

	_ = cb.Execute(func() error { return errors.New("fail") })

	time.Sleep(5 * time.Millisecond)

	// Half-open attempt fails — should reopen.
	_ = cb.Execute(func() error { return errors.New("fail again") })
	if cb.State() != CircuitOpen {
		t.Errorf("got state %v, want open after half-open failure", cb.State())
	}
}

func TestCircuitBreaker_SuccessResetsFailureCount(t *testing.T) {
	cfg := CircuitBreakerConfig{
		MaxFailures:  3,
		ResetTimeout: 1 * time.Minute,
	}
	cb := NewCircuitBreaker(cfg)

	// 2 failures, then success, then 2 more failures — should not open.
	_ = cb.Execute(func() error { return errors.New("fail") })
	_ = cb.Execute(func() error { return errors.New("fail") })
	_ = cb.Execute(func() error { return nil })
	_ = cb.Execute(func() error { return errors.New("fail") })
	_ = cb.Execute(func() error { return errors.New("fail") })

	if cb.State() != CircuitClosed {
		t.Errorf("got state %v, want closed", cb.State())
	}
}

func TestCircuitBreakerRegistry_CreatesPerType(t *testing.T) {
	reg := NewCircuitBreakerRegistry(DefaultCircuitBreakerConfig())

	cb1 := reg.Get("email")
	cb2 := reg.Get("sms")
	cb3 := reg.Get("email")

	if cb1 == cb2 {
		t.Error("different task types should have different circuit breakers")
	}
	if cb1 != cb3 {
		t.Error("same task type should return same circuit breaker")
	}
}

func TestCircuitState_String(t *testing.T) {
	tests := []struct {
		state CircuitState
		want  string
	}{
		{CircuitClosed, "closed"},
		{CircuitOpen, "open"},
		{CircuitHalfOpen, "half-open"},
		{CircuitState(99), "unknown"},
	}

	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			if got := tt.state.String(); got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}