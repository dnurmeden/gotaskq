package worker

import (
	"context"
	"testing"
)

func BenchmarkRegistry_Get(b *testing.B) {
	registry := NewRegistry()

	type Payload struct {
		Message string `json:"message"`
	}

	Register[Payload](registry, "send_email", func(_ context.Context, _ Payload) error {
		return nil
	})
	Register[Payload](registry, "process_order", func(_ context.Context, _ Payload) error {
		return nil
	})
	Register[Payload](registry, "generate_report", func(_ context.Context, _ Payload) error {
		return nil
	})

	b.ResetTimer()
	for range b.N {
		h, err := registry.Get("send_email")
		if err != nil {
			b.Fatal(err)
		}
		_ = h
	}
}

func BenchmarkTypedHandler_Execute(b *testing.B) {
	registry := NewRegistry()

	type EmailPayload struct {
		To      string `json:"to"`
		Subject string `json:"subject"`
	}

	Register[EmailPayload](registry, "send_email", func(_ context.Context, p EmailPayload) error {
		_ = p.To
		return nil
	})

	handler, _ := registry.Get("send_email")
	payload := []byte(`{"to":"user@example.com","subject":"Bench"}`)
	ctx := context.Background()

	b.ResetTimer()
	for range b.N {
		if err := handler(ctx, payload); err != nil {
			b.Fatal(err)
		}
	}
}