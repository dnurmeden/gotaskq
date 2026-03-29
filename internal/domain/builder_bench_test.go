package domain

import (
	"testing"
	"time"
)

func BenchmarkNewTask_Build(b *testing.B) {
	type payload struct {
		To      string `json:"to"`
		Subject string `json:"subject"`
		Body    string `json:"body"`
	}

	p := payload{
		To:      "user@example.com",
		Subject: "Benchmark Test",
		Body:    "This is a benchmark test payload.",
	}

	b.ResetTimer()
	for range b.N {
		task, err := NewTask("send_email", p).
			Priority(PriorityCritical).
			MaxRetries(3).
			Timeout(30 * time.Second).
			Queue("critical").
			Unique(24 * time.Hour).
			Build()
		if err != nil {
			b.Fatal(err)
		}
		_ = task
	}
}

func BenchmarkNewTask_BuildMinimal(b *testing.B) {
	for range b.N {
		task, err := NewTask("ping", nil).Build()
		if err != nil {
			b.Fatal(err)
		}
		_ = task
	}
}

func BenchmarkGenerateID(b *testing.B) {
	for range b.N {
		_ = GenerateID()
	}
}