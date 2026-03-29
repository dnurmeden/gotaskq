package http

import (
	"context"
	"encoding/json"
	"net/http"
	"time"
)

// HealthChecker defines a component that can report its health.
type HealthChecker interface {
	Ping(ctx context.Context) error
}

// HealthProbe manages health and readiness endpoints with real dependency checks.
type HealthProbe struct {
	checks map[string]HealthChecker
}

// NewHealthProbe creates a health probe with named dependency checkers.
func NewHealthProbe(checks map[string]HealthChecker) *HealthProbe {
	return &HealthProbe{checks: checks}
}

// HealthzHandler returns 200 if the process is alive.
func (h *HealthProbe) HealthzHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"}) //nolint:errcheck
}

// ReadyzHandler returns 200 only if all dependencies are reachable.
func (h *HealthProbe) ReadyzHandler(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	result := make(map[string]string)
	allOK := true

	for name, checker := range h.checks {
		if err := checker.Ping(ctx); err != nil {
			result[name] = err.Error()
			allOK = false
		} else {
			result[name] = "ok"
		}
	}

	if allOK {
		result["status"] = "ready"
	} else {
		result["status"] = "not ready"
	}

	w.Header().Set("Content-Type", "application/json")
	if allOK {
		w.WriteHeader(http.StatusOK)
	} else {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	json.NewEncoder(w).Encode(result) //nolint:errcheck
}