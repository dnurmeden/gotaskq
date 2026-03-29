// Package observability provides Prometheus metrics, OpenTelemetry tracing,
// and structured logging configuration.
package observability

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Metrics holds all Prometheus metrics for the application.
type Metrics struct {
	// Broker metrics.
	TasksEnqueuedTotal *prometheus.CounterVec
	TasksDequeuedTotal *prometheus.CounterVec
	TasksAckedTotal    *prometheus.CounterVec
	TasksNackedTotal   *prometheus.CounterVec
	QueueDepth         *prometheus.GaugeVec

	// Worker metrics.
	TaskDurationSeconds  *prometheus.HistogramVec
	TasksProcessedTotal  *prometheus.CounterVec
	TasksFailedTotal     *prometheus.CounterVec
	TasksRetriedTotal    *prometheus.CounterVec
	TasksDeadTotal       *prometheus.CounterVec
	WorkerPoolActive     prometheus.Gauge
	WorkerPoolCapacity   prometheus.Gauge

	// Circuit breaker metrics.
	CircuitBreakerState  *prometheus.GaugeVec
	CircuitBreakerTrips  *prometheus.CounterVec

	// Scheduler metrics.
	CronJobsExecutedTotal *prometheus.CounterVec
	DelayedTasksPromoted  *prometheus.CounterVec
}

// NewMetrics registers and returns all application metrics.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	factory := promauto.With(reg)

	return &Metrics{
		TasksEnqueuedTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "gotaskq_broker_tasks_enqueued_total",
			Help: "Total number of tasks enqueued to the broker.",
		}, []string{"queue", "priority", "task_type"}),

		TasksDequeuedTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "gotaskq_broker_tasks_dequeued_total",
			Help: "Total number of tasks dequeued from the broker.",
		}, []string{"queue", "priority"}),

		TasksAckedTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "gotaskq_broker_tasks_acked_total",
			Help: "Total number of tasks acknowledged.",
		}, []string{"queue"}),

		TasksNackedTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "gotaskq_broker_tasks_nacked_total",
			Help: "Total number of tasks negatively acknowledged.",
		}, []string{"queue"}),

		QueueDepth: factory.NewGaugeVec(prometheus.GaugeOpts{
			Name: "gotaskq_broker_queue_depth",
			Help: "Current number of tasks in each queue.",
		}, []string{"queue", "priority"}),

		TaskDurationSeconds: factory.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "gotaskq_worker_task_duration_seconds",
			Help:    "Duration of task processing in seconds.",
			Buckets: prometheus.ExponentialBuckets(0.001, 2, 16),
		}, []string{"task_type", "status"}),

		TasksProcessedTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "gotaskq_worker_tasks_processed_total",
			Help: "Total number of tasks processed by workers.",
		}, []string{"task_type"}),

		TasksFailedTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "gotaskq_worker_tasks_failed_total",
			Help: "Total number of tasks that failed processing.",
		}, []string{"task_type"}),

		TasksRetriedTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "gotaskq_worker_tasks_retried_total",
			Help: "Total number of task retry attempts.",
		}, []string{"task_type"}),

		TasksDeadTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "gotaskq_worker_tasks_dead_total",
			Help: "Total number of tasks moved to dead-letter queue.",
		}, []string{"task_type"}),

		WorkerPoolActive: factory.NewGauge(prometheus.GaugeOpts{
			Name: "gotaskq_worker_pool_active",
			Help: "Number of currently active worker goroutines.",
		}),

		WorkerPoolCapacity: factory.NewGauge(prometheus.GaugeOpts{
			Name: "gotaskq_worker_pool_capacity",
			Help: "Maximum number of concurrent workers.",
		}),

		CircuitBreakerState: factory.NewGaugeVec(prometheus.GaugeOpts{
			Name: "gotaskq_worker_circuit_breaker_state",
			Help: "Current state of the circuit breaker (0=closed, 1=open, 2=half-open).",
		}, []string{"task_type"}),

		CircuitBreakerTrips: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "gotaskq_worker_circuit_breaker_trips_total",
			Help: "Total number of times a circuit breaker tripped to open state.",
		}, []string{"task_type"}),

		CronJobsExecutedTotal: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "gotaskq_scheduler_cron_jobs_executed_total",
			Help: "Total number of cron job executions.",
		}, []string{"name"}),

		DelayedTasksPromoted: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "gotaskq_scheduler_delayed_tasks_promoted_total",
			Help: "Total number of delayed tasks promoted to ready queues.",
		}, []string{"queue"}),
	}
}
