package worker

import (
	"encoding/json"
	"fmt"
	"sync"

	"context"

	"github.com/nurmeden/gotaskq/internal/domain"
)

// RawHandler processes a task's raw payload bytes.
type RawHandler func(ctx context.Context, payload []byte) error

// Registry stores task type to handler mappings. It is safe for concurrent use.
type Registry struct {
	mu       sync.RWMutex
	handlers map[string]RawHandler
}

// NewRegistry creates an empty handler registry.
func NewRegistry() *Registry {
	return &Registry{
		handlers: make(map[string]RawHandler),
	}
}

// Register adds a type-safe handler for the given task type using generics.
// The payload is automatically deserialized from JSON into the type parameter T.
func Register[T any](r *Registry, taskType string, handler func(ctx context.Context, payload T) error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.handlers[taskType] = func(ctx context.Context, raw []byte) error {
		var payload T
		if err := json.Unmarshal(raw, &payload); err != nil {
			return fmt.Errorf("unmarshal %s payload: %w", taskType, err)
		}
		return handler(ctx, payload)
	}
}

// RegisterRaw adds a raw handler that receives unparsed payload bytes.
func (r *Registry) RegisterRaw(taskType string, handler RawHandler) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.handlers[taskType] = handler
}

// Get retrieves the handler for the given task type.
// Returns domain.ErrHandlerNotFound if no handler is registered.
func (r *Registry) Get(taskType string) (RawHandler, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	h, ok := r.handlers[taskType]
	if !ok {
		return nil, domain.ErrHandlerNotFound
	}
	return h, nil
}
