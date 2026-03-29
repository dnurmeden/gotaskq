package worker

import (
	"context"
	"time"

	"github.com/nurmeden/gotaskq/internal/domain"
	"github.com/nurmeden/gotaskq/internal/observability"
)

// WithPrometheusMetrics creates middleware that records task processing metrics
// using Prometheus counters and histograms.
func WithPrometheusMetrics(m *observability.Metrics) Middleware {
	return func(next Handler) Handler {
		return func(ctx context.Context, task *domain.Task) error {
			m.WorkerPoolActive.Inc()
			defer m.WorkerPoolActive.Dec()

			start := time.Now()
			err := next(ctx, task)
			duration := time.Since(start)

			status := "completed"
			if err != nil {
				status = "failed"
				m.TasksFailedTotal.WithLabelValues(task.Type).Inc()
			}

			m.TasksProcessedTotal.WithLabelValues(task.Type).Inc()
			m.TaskDurationSeconds.WithLabelValues(task.Type, status).Observe(duration.Seconds())

			return err
		}
	}
}