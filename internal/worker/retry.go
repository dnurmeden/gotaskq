package worker

import (
	"math"
	"math/rand/v2"
	"time"
)

// RetryPolicy configures how failed tasks are retried.
type RetryPolicy struct {
	// MaxRetries is the maximum number of retry attempts.
	MaxRetries int
	// InitialInterval is the base delay before the first retry.
	InitialInterval time.Duration
	// MaxInterval caps the backoff duration.
	MaxInterval time.Duration
	// Multiplier is the factor by which the interval increases each attempt.
	Multiplier float64
}

// DefaultRetryPolicy returns a sensible default retry configuration.
func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{
		MaxRetries:      3,
		InitialInterval: 1 * time.Second,
		MaxInterval:     5 * time.Minute,
		Multiplier:      2.0,
	}
}

// Backoff calculates the delay before the next retry attempt using
// exponential backoff with full jitter.
//
// The formula is: min(maxInterval, initialInterval * multiplier^attempt) * rand(0, 1)
//
// Full jitter prevents thundering-herd effects when many tasks retry simultaneously.
func (p RetryPolicy) Backoff(attempt int) time.Duration {
	if attempt < 0 {
		attempt = 0
	}

	delay := float64(p.InitialInterval) * math.Pow(p.Multiplier, float64(attempt))
	if delay > float64(p.MaxInterval) {
		delay = float64(p.MaxInterval)
	}

	// Full jitter: uniform random between 0 and calculated delay.
	jittered := time.Duration(rand.Float64() * delay)

	return jittered
}

// ShouldRetry returns true if the task has remaining retry attempts.
func (p RetryPolicy) ShouldRetry(attempt int) bool {
	return attempt < p.MaxRetries
}