// Package worker implements the task processing engine with a configurable
// goroutine pool, typed handler registry, middleware chain, and retry logic.
package worker

import (
	"context"
	"fmt"
	"log/slog"
	"runtime"
	"sync"
	"time"

	"github.com/nurmeden/gotaskq/internal/domain"
)

// Pool manages a pool of goroutines that dequeue and process tasks.
type Pool struct {
	broker      domain.Broker
	registry    *Registry
	logger      *slog.Logger
	concurrency int
	queue       string
	middleware  Middleware

	sem    chan struct{}
	closed chan struct{}
	wg     sync.WaitGroup
}

// Option configures the worker Pool.
type Option func(*Pool)

// WithConcurrency sets the number of concurrent worker goroutines.
func WithConcurrency(n int) Option {
	return func(p *Pool) {
		if n > 0 {
			p.concurrency = n
		}
	}
}

// WithQueue sets the queue name to consume from.
func WithQueue(name string) Option {
	return func(p *Pool) { p.queue = name }
}

// WithPoolLogger sets the structured logger for the pool.
func WithPoolLogger(l *slog.Logger) Option {
	return func(p *Pool) { p.logger = l }
}

// WithMiddleware sets the middleware chain applied to every handler invocation.
func WithMiddleware(mw Middleware) Option {
	return func(p *Pool) { p.middleware = mw }
}

// NewPool creates a new worker pool with the given broker, handler registry,
// and functional options.
func NewPool(broker domain.Broker, registry *Registry, opts ...Option) *Pool {
	p := &Pool{
		broker:      broker,
		registry:    registry,
		logger:      slog.Default(),
		concurrency: runtime.NumCPU(),
		queue:       "default",
		closed:      make(chan struct{}),
	}
	for _, opt := range opts {
		opt(p)
	}
	p.sem = make(chan struct{}, p.concurrency)
	return p
}

// Start begins consuming tasks from the queue. It launches worker goroutines
// up to the configured concurrency limit. Start is non-blocking.
func (p *Pool) Start(ctx context.Context) {
	p.logger.InfoContext(ctx, "worker pool starting",
		slog.Int("concurrency", p.concurrency),
		slog.String("queue", p.queue),
	)

	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		p.run(ctx)
	}()
}

// Shutdown gracefully stops the pool by waiting for all in-flight tasks
// to complete or the context to expire.
func (p *Pool) Shutdown(ctx context.Context) error {
	close(p.closed)

	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		p.logger.Info("worker pool stopped gracefully")
		return nil
	case <-ctx.Done():
		return fmt.Errorf("worker pool shutdown: %w", ctx.Err())
	}
}

// run is the main loop that dequeues tasks and dispatches them to workers.
func (p *Pool) run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-p.closed:
			return
		case p.sem <- struct{}{}:
		}

		task, err := p.broker.Dequeue(ctx, p.queue)
		if err != nil {
			<-p.sem
			select {
			case <-ctx.Done():
				return
			case <-p.closed:
				return
			default:
				p.logger.ErrorContext(ctx, "dequeue failed",
					slog.Any("error", err),
				)
				time.Sleep(time.Second)
				continue
			}
		}

		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			defer func() { <-p.sem }()
			p.processTask(ctx, task)
		}()
	}
}

// processTask executes the handler for a single task, applying middleware,
// and handling ack/nack.
func (p *Pool) processTask(ctx context.Context, task *domain.Task) {
	if task.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, task.Timeout)
		defer cancel()
	}

	handler, err := p.registry.Get(task.Type)
	if err != nil {
		p.logger.ErrorContext(ctx, "handler not found",
			slog.String("task_id", task.ID),
			slog.String("task_type", task.Type),
		)
		if nackErr := p.broker.Nack(ctx, task.ID); nackErr != nil {
			p.logger.ErrorContext(ctx, "nack failed",
				slog.String("task_id", task.ID),
				slog.Any("error", nackErr),
			)
		}
		return
	}

	// Apply middleware if configured.
	var h Handler = func(ctx context.Context, t *domain.Task) error {
		return handler(ctx, t.Payload)
	}
	if p.middleware != nil {
		h = p.middleware(h)
	}

	if err := h(ctx, task); err != nil {
		p.logger.ErrorContext(ctx, "task processing failed",
			slog.String("task_id", task.ID),
			slog.String("task_type", task.Type),
			slog.Any("error", err),
		)
		if nackErr := p.broker.Nack(ctx, task.ID); nackErr != nil {
			p.logger.ErrorContext(ctx, "nack failed",
				slog.String("task_id", task.ID),
				slog.Any("error", nackErr),
			)
		}
		return
	}

	if err := p.broker.Ack(ctx, task.ID); err != nil {
		p.logger.ErrorContext(ctx, "ack failed",
			slog.String("task_id", task.ID),
			slog.Any("error", err),
		)
	}
}
