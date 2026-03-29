package worker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/nurmeden/gotaskq/internal/domain"
)

// CircuitState represents the current state of a circuit breaker.
type CircuitState int

const (
	// CircuitClosed means the circuit is healthy — requests pass through.
	CircuitClosed CircuitState = iota
	// CircuitOpen means the circuit has tripped — requests are rejected.
	CircuitOpen
	// CircuitHalfOpen means the circuit is testing — a single request is allowed through.
	CircuitHalfOpen
)

// String returns the human-readable name of the circuit state.
func (s CircuitState) String() string {
	switch s {
	case CircuitClosed:
		return "closed"
	case CircuitOpen:
		return "open"
	case CircuitHalfOpen:
		return "half-open"
	default:
		return "unknown"
	}
}

// ErrCircuitOpen is returned when a request is rejected by an open circuit breaker.
var ErrCircuitOpen = errors.New("circuit breaker is open")

// CircuitBreakerConfig configures the circuit breaker behavior.
type CircuitBreakerConfig struct {
	// MaxFailures is the number of consecutive failures before the circuit opens.
	MaxFailures int
	// ResetTimeout is how long the circuit stays open before moving to half-open.
	ResetTimeout time.Duration
}

// DefaultCircuitBreakerConfig returns sensible defaults.
func DefaultCircuitBreakerConfig() CircuitBreakerConfig {
	return CircuitBreakerConfig{
		MaxFailures:  5,
		ResetTimeout: 30 * time.Second,
	}
}

// CircuitBreaker implements the circuit breaker pattern for a single handler type.
type CircuitBreaker struct {
	mu          sync.Mutex
	state       CircuitState
	failures    int
	lastFailure time.Time
	config      CircuitBreakerConfig
}

// NewCircuitBreaker creates a circuit breaker with the given configuration.
func NewCircuitBreaker(cfg CircuitBreakerConfig) *CircuitBreaker {
	return &CircuitBreaker{
		state:  CircuitClosed,
		config: cfg,
	}
}

// Execute runs the given function through the circuit breaker.
// Returns ErrCircuitOpen if the circuit is open and the reset timeout hasn't elapsed.
func (cb *CircuitBreaker) Execute(fn func() error) error {
	cb.mu.Lock()

	switch cb.state {
	case CircuitOpen:
		if time.Since(cb.lastFailure) > cb.config.ResetTimeout {
			cb.state = CircuitHalfOpen
			cb.mu.Unlock()
		} else {
			cb.mu.Unlock()
			return ErrCircuitOpen
		}
	case CircuitHalfOpen:
		cb.mu.Unlock()
	default:
		cb.mu.Unlock()
	}

	err := fn()

	cb.mu.Lock()
	defer cb.mu.Unlock()

	if err != nil {
		cb.failures++
		cb.lastFailure = time.Now()
		if cb.failures >= cb.config.MaxFailures {
			cb.state = CircuitOpen
		}
		return err
	}

	// Success — reset the breaker.
	cb.failures = 0
	cb.state = CircuitClosed

	return nil
}

// State returns the current circuit state.
func (cb *CircuitBreaker) State() CircuitState {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.state
}

// CircuitBreakerRegistry manages per-handler-type circuit breakers.
type CircuitBreakerRegistry struct {
	mu       sync.Mutex
	breakers map[string]*CircuitBreaker
	config   CircuitBreakerConfig
}

// NewCircuitBreakerRegistry creates a registry with the given default configuration.
func NewCircuitBreakerRegistry(cfg CircuitBreakerConfig) *CircuitBreakerRegistry {
	return &CircuitBreakerRegistry{
		breakers: make(map[string]*CircuitBreaker),
		config:   cfg,
	}
}

// Get returns the circuit breaker for the given task type, creating one if needed.
func (r *CircuitBreakerRegistry) Get(taskType string) *CircuitBreaker {
	r.mu.Lock()
	defer r.mu.Unlock()

	cb, ok := r.breakers[taskType]
	if !ok {
		cb = NewCircuitBreaker(r.config)
		r.breakers[taskType] = cb
	}
	return cb
}

// WithCircuitBreaker creates middleware that applies per-handler-type circuit breaking.
func WithCircuitBreaker(registry *CircuitBreakerRegistry) Middleware {
	return func(next Handler) Handler {
		return func(ctx context.Context, task *domain.Task) error {
			cb := registry.Get(task.Type)
			return cb.Execute(func() error {
				return next(ctx, task)
			})
		}
	}
}

// WithRetry creates middleware that retries failed tasks according to the retry policy.
// When retries are exhausted, it returns a RetryExhaustedError.
func WithRetry(policy RetryPolicy) Middleware {
	return func(next Handler) Handler {
		return func(ctx context.Context, task *domain.Task) error {
			err := next(ctx, task)
			if err == nil {
				return nil
			}

			maxRetries := policy.MaxRetries
			if task.MaxRetries > 0 {
				maxRetries = task.MaxRetries
			}

			for attempt := task.RetryCount; attempt < maxRetries; attempt++ {
				delay := policy.Backoff(attempt)

				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(delay):
				}

				task.RetryCount = attempt + 1
				err = next(ctx, task)
				if err == nil {
					return nil
				}
			}

			return &domain.RetryExhaustedError{
				TaskID:   task.ID,
				TaskType: task.Type,
				Attempts: maxRetries,
				LastErr:  err,
			}
		}
	}
}

// WithMetricsFunc creates middleware that calls the provided function
// with task duration and error information after each task completes.
func WithMetricsFunc(observe func(taskType string, duration time.Duration, err error)) Middleware {
	return func(next Handler) Handler {
		return func(ctx context.Context, task *domain.Task) error {
			start := time.Now()
			err := next(ctx, task)
			observe(task.Type, time.Since(start), err)
			return err
		}
	}
}

// ErrCircuitOpenWrapped wraps ErrCircuitOpen with task context.
func ErrCircuitOpenWrapped(taskID, taskType string) error {
	return fmt.Errorf("task %s (%s): %w", taskID, taskType, ErrCircuitOpen)
}