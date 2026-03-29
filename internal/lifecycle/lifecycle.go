// Package lifecycle provides phased graceful shutdown orchestration.
// Components are shut down in declared phases, with parallelism within each phase.
package lifecycle

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sort"
	"sync"
	"syscall"
	"time"
)

// Shutdowner is implemented by any component that supports graceful shutdown.
type Shutdowner interface {
	Shutdown(ctx context.Context) error
}

// Phase determines the order in which components are shut down.
// Lower values are shut down first.
type Phase int

const (
	// PhaseLast shuts down first — stop accepting new work (HTTP servers).
	PhaseLast Phase = 0
	// PhaseMain shuts down second — drain in-flight work (workers).
	PhaseMain Phase = 1
	// PhaseInfra shuts down last — close infrastructure connections (DB, Redis).
	PhaseInfra Phase = 2
)

type component struct {
	name       string
	shutdowner Shutdowner
	phase      Phase
}

// App manages the lifecycle of all registered components.
type App struct {
	components  []component
	gracePeriod time.Duration
	logger      *slog.Logger
}

// AppOption configures the App.
type AppOption func(*App)

// WithGracePeriod sets the maximum time allowed for the entire shutdown process.
func WithGracePeriod(d time.Duration) AppOption {
	return func(a *App) { a.gracePeriod = d }
}

// WithAppLogger sets the structured logger for lifecycle events.
func WithAppLogger(l *slog.Logger) AppOption {
	return func(a *App) { a.logger = l }
}

// New creates a new lifecycle App.
func New(opts ...AppOption) *App {
	a := &App{
		gracePeriod: 30 * time.Second,
		logger:      slog.Default(),
	}
	for _, opt := range opts {
		opt(a)
	}
	return a
}

// Add registers a component for managed shutdown at the given phase.
func (a *App) Add(name string, s Shutdowner, phase Phase) {
	a.components = append(a.components, component{
		name:       name,
		shutdowner: s,
		phase:      phase,
	})
}

// Run blocks until a SIGINT or SIGTERM signal is received, then performs
// a phased graceful shutdown of all registered components.
func (a *App) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case sig := <-sigCh:
		a.logger.Info("received shutdown signal", slog.String("signal", sig.String()))
	case <-ctx.Done():
		a.logger.Info("context cancelled, shutting down")
	}

	signal.Stop(sigCh)
	return a.shutdown()
}

// shutdown performs the phased shutdown of all components.
func (a *App) shutdown() error {
	ctx, cancel := context.WithTimeout(context.Background(), a.gracePeriod)
	defer cancel()

	// Group components by phase.
	phases := make(map[Phase][]component)
	for _, c := range a.components {
		phases[c.phase] = append(phases[c.phase], c)
	}

	// Sort phase keys.
	phaseOrder := make([]Phase, 0, len(phases))
	for p := range phases {
		phaseOrder = append(phaseOrder, p)
	}
	sort.Slice(phaseOrder, func(i, j int) bool {
		return phaseOrder[i] < phaseOrder[j]
	})

	var errs []error

	for _, phase := range phaseOrder {
		components := phases[phase]
		a.logger.Info("shutting down phase",
			slog.Int("phase", int(phase)),
			slog.Int("components", len(components)),
		)

		// Shut down all components in this phase in parallel.
		var wg sync.WaitGroup
		errCh := make(chan error, len(components))

		for _, c := range components {
			wg.Add(1)
			go func() {
				defer wg.Done()
				a.logger.Info("shutting down component", slog.String("name", c.name))
				if err := c.shutdowner.Shutdown(ctx); err != nil {
					errCh <- fmt.Errorf("shutdown %s: %w", c.name, err)
				}
			}()
		}

		wg.Wait()
		close(errCh)

		for err := range errCh {
			errs = append(errs, err)
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("shutdown errors: %v", errs)
	}

	a.logger.Info("shutdown complete")
	return nil
}