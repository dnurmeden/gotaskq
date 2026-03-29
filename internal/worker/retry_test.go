package worker

import (
	"testing"
	"time"
)

func TestRetryPolicy_Backoff_ExponentialGrowth(t *testing.T) {
	policy := RetryPolicy{
		MaxRetries:      5,
		InitialInterval: 1 * time.Second,
		MaxInterval:     1 * time.Minute,
		Multiplier:      2.0,
	}

	// Run multiple iterations to verify the backoff stays within expected bounds.
	for attempt := range 5 {
		maxExpected := float64(policy.InitialInterval) * pow(policy.Multiplier, float64(attempt))
		if maxExpected > float64(policy.MaxInterval) {
			maxExpected = float64(policy.MaxInterval)
		}

		for range 100 {
			backoff := policy.Backoff(attempt)
			if backoff < 0 {
				t.Errorf("attempt %d: got negative backoff %v", attempt, backoff)
			}
			if float64(backoff) > maxExpected {
				t.Errorf("attempt %d: backoff %v exceeds max %v", attempt, backoff, time.Duration(int64(maxExpected)))
			}
		}
	}
}

func TestRetryPolicy_Backoff_RespectsMaxInterval(t *testing.T) {
	policy := RetryPolicy{
		MaxRetries:      10,
		InitialInterval: 1 * time.Second,
		MaxInterval:     5 * time.Second,
		Multiplier:      10.0,
	}

	for range 100 {
		backoff := policy.Backoff(5)
		if backoff > policy.MaxInterval {
			t.Errorf("backoff %v exceeds max interval %v", backoff, policy.MaxInterval)
		}
	}
}

func TestRetryPolicy_ShouldRetry(t *testing.T) {
	policy := RetryPolicy{MaxRetries: 3}

	tests := []struct {
		name    string
		attempt int
		want    bool
	}{
		{"first attempt", 0, true},
		{"second attempt", 1, true},
		{"third attempt", 2, true},
		{"exhausted", 3, false},
		{"over limit", 4, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := policy.ShouldRetry(tt.attempt); got != tt.want {
				t.Errorf("ShouldRetry(%d) = %v, want %v", tt.attempt, got, tt.want)
			}
		})
	}
}

func TestDefaultRetryPolicy(t *testing.T) {
	p := DefaultRetryPolicy()
	if p.MaxRetries != 3 {
		t.Errorf("got max retries %d, want 3", p.MaxRetries)
	}
	if p.InitialInterval != 1*time.Second {
		t.Errorf("got initial interval %v, want 1s", p.InitialInterval)
	}
	if p.Multiplier != 2.0 {
		t.Errorf("got multiplier %f, want 2.0", p.Multiplier)
	}
}

func pow(base, exp float64) float64 {
	result := 1.0
	for range int(exp) {
		result *= base
	}
	return result
}