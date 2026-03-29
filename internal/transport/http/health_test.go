package http

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

type mockChecker struct {
	err error
}

func (m *mockChecker) Ping(_ context.Context) error {
	return m.err
}

func TestHealthProbe_Healthz_AlwaysOK(t *testing.T) {
	probe := NewHealthProbe(nil)

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	probe.HealthzHandler(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("got status %d, want %d", rec.Code, http.StatusOK)
	}
}

func TestHealthProbe_Readyz_AllHealthy(t *testing.T) {
	probe := NewHealthProbe(map[string]HealthChecker{
		"redis":    &mockChecker{},
		"postgres": &mockChecker{},
	})

	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()
	probe.ReadyzHandler(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("got status %d, want %d", rec.Code, http.StatusOK)
	}
}

func TestHealthProbe_Readyz_DependencyDown(t *testing.T) {
	probe := NewHealthProbe(map[string]HealthChecker{
		"redis":    &mockChecker{},
		"postgres": &mockChecker{err: errors.New("connection refused")},
	})

	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()
	probe.ReadyzHandler(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("got status %d, want %d", rec.Code, http.StatusServiceUnavailable)
	}
}

func TestHealthProbe_Readyz_NoCheckers(t *testing.T) {
	probe := NewHealthProbe(map[string]HealthChecker{})

	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()
	probe.ReadyzHandler(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("got status %d, want %d", rec.Code, http.StatusOK)
	}
}