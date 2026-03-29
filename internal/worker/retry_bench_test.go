package worker

import (
	"testing"
	"time"
)

func BenchmarkRetryPolicy_Backoff(b *testing.B) {
	policy := RetryPolicy{
		MaxRetries:      10,
		InitialInterval: 1 * time.Second,
		MaxInterval:     5 * time.Minute,
		Multiplier:      2.0,
	}

	b.ResetTimer()
	for range b.N {
		_ = policy.Backoff(3)
	}
}