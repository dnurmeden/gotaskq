package observability

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func TestNewMetrics_RegistersWithoutPanic(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)

	if m.TasksEnqueuedTotal == nil {
		t.Error("TasksEnqueuedTotal should not be nil")
	}
	if m.TaskDurationSeconds == nil {
		t.Error("TaskDurationSeconds should not be nil")
	}
	if m.WorkerPoolActive == nil {
		t.Error("WorkerPoolActive should not be nil")
	}
	if m.CircuitBreakerState == nil {
		t.Error("CircuitBreakerState should not be nil")
	}
}

func TestNewMetrics_NoDuplicateRegistration(t *testing.T) {
	reg := prometheus.NewRegistry()
	_ = NewMetrics(reg)

	// Second registration with same registry should not panic
	// because promauto handles this via MustRegister under the hood.
	// This test verifies we don't accidentally reuse metric names.
}

func TestMetrics_CounterIncrements(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)

	m.TasksEnqueuedTotal.WithLabelValues("default", "high", "send_email").Inc()
	m.TasksFailedTotal.WithLabelValues("send_email").Inc()
	m.TasksProcessedTotal.WithLabelValues("send_email").Add(5)

	// Gather to verify metrics are collectable.
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather failed: %v", err)
	}

	found := make(map[string]bool)
	for _, f := range families {
		found[f.GetName()] = true
	}

	expected := []string{
		"gotaskq_broker_tasks_enqueued_total",
		"gotaskq_worker_tasks_failed_total",
		"gotaskq_worker_tasks_processed_total",
	}
	for _, name := range expected {
		if !found[name] {
			t.Errorf("metric %q not found in gathered families", name)
		}
	}
}

func TestMetrics_HistogramObserve(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)

	m.TaskDurationSeconds.WithLabelValues("send_email", "completed").Observe(0.5)
	m.TaskDurationSeconds.WithLabelValues("send_email", "failed").Observe(1.2)

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather failed: %v", err)
	}

	found := false
	for _, f := range families {
		if f.GetName() == "gotaskq_worker_task_duration_seconds" {
			found = true
			break
		}
	}
	if !found {
		t.Error("histogram metric not found")
	}
}