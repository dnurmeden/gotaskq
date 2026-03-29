package worker

import (
	"context"
	"errors"
	"testing"

	"github.com/nurmeden/gotaskq/internal/domain"
)

func TestRegister_TypeSafeHandler(t *testing.T) {
	type EmailPayload struct {
		To      string `json:"to"`
		Subject string `json:"subject"`
	}

	registry := NewRegistry()
	var received EmailPayload

	Register[EmailPayload](registry, "send_email", func(ctx context.Context, p EmailPayload) error {
		received = p
		return nil
	})

	handler, err := registry.Get("send_email")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	payload := []byte(`{"to":"user@example.com","subject":"Hello"}`)
	if err := handler(context.Background(), payload); err != nil {
		t.Fatalf("handler error: %v", err)
	}

	if received.To != "user@example.com" {
		t.Errorf("got to %q, want %q", received.To, "user@example.com")
	}
	if received.Subject != "Hello" {
		t.Errorf("got subject %q, want %q", received.Subject, "Hello")
	}
}

func TestRegister_InvalidPayload_ReturnsError(t *testing.T) {
	type Payload struct {
		Count int `json:"count"`
	}

	registry := NewRegistry()
	Register[Payload](registry, "count", func(ctx context.Context, p Payload) error {
		return nil
	})

	handler, _ := registry.Get("count")
	err := handler(context.Background(), []byte(`not json`))
	if err == nil {
		t.Fatal("expected error for invalid JSON payload")
	}
}

func TestRegistry_Get_NotFound(t *testing.T) {
	registry := NewRegistry()

	_, err := registry.Get("nonexistent")
	if !errors.Is(err, domain.ErrHandlerNotFound) {
		t.Errorf("got error %v, want ErrHandlerNotFound", err)
	}
}

func TestRegistry_RegisterRaw(t *testing.T) {
	registry := NewRegistry()
	called := false

	registry.RegisterRaw("raw_task", func(ctx context.Context, payload []byte) error {
		called = true
		return nil
	})

	handler, err := registry.Get("raw_task")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if err := handler(context.Background(), nil); err != nil {
		t.Fatalf("handler error: %v", err)
	}
	if !called {
		t.Error("expected handler to be called")
	}
}