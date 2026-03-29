// Package dashboard provides a monitoring web UI with Server-Sent Events
// for real-time queue statistics.
package dashboard

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"time"

	"github.com/nurmeden/gotaskq/internal/domain"
)

//go:embed static/*
var staticFS embed.FS

// StatsProvider retrieves queue statistics for the dashboard.
type StatsProvider interface {
	GetQueueStats(ctx context.Context) (*QueueStats, error)
}

// QueueStats holds aggregated queue statistics.
type QueueStats struct {
	Queues     []QueueInfo `json:"queues"`
	TotalTasks int         `json:"total_tasks"`
	ActiveTasks int        `json:"active_tasks"`
	FailedTasks int        `json:"failed_tasks"`
	DeadTasks   int        `json:"dead_tasks"`
	UpdatedAt   time.Time  `json:"updated_at"`
}

// QueueInfo holds statistics for a single queue.
type QueueInfo struct {
	Name     string `json:"name"`
	Pending  int    `json:"pending"`
	Active   int    `json:"active"`
	Failed   int    `json:"failed"`
	Dead     int    `json:"dead"`
}

// taskLister is the storage interface for reading tasks.
type taskLister interface {
	ListTasks(ctx context.Context, queue, taskType string, status domain.TaskStatus, cursor string, limit int) ([]*domain.Task, string, error)
}

// Handler serves the dashboard UI and SSE endpoint.
type Handler struct {
	storage  taskLister
	logger   *slog.Logger
	mux      *http.ServeMux
}

// NewHandler creates a new dashboard handler.
func NewHandler(storage taskLister, logger *slog.Logger) *Handler {
	h := &Handler{
		storage: storage,
		logger:  logger,
		mux:     http.NewServeMux(),
	}

	// Serve embedded static files.
	staticSub, err := fs.Sub(staticFS, "static")
	if err != nil {
		logger.Error("failed to create sub filesystem", slog.Any("error", err))
	}

	h.mux.Handle("GET /dashboard/", http.StripPrefix("/dashboard/", http.FileServer(http.FS(staticSub))))
	h.mux.HandleFunc("GET /dashboard/api/stats", h.handleStats)
	h.mux.HandleFunc("GET /dashboard/api/events", h.handleSSE)
	h.mux.HandleFunc("GET /dashboard/api/tasks", h.handleTasks)

	return h
}

// ServeHTTP implements http.Handler.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mux.ServeHTTP(w, r)
}

// handleStats returns current queue statistics as JSON.
func (h *Handler) handleStats(w http.ResponseWriter, r *http.Request) {
	stats, err := h.collectStats(r.Context())
	if err != nil {
		http.Error(w, fmt.Sprintf(`{"error":"%s"}`, err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(stats) //nolint:errcheck
}

// handleSSE streams queue statistics via Server-Sent Events.
func (h *Handler) handleSSE(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming not supported", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
			stats, err := h.collectStats(r.Context())
			if err != nil {
				h.logger.ErrorContext(r.Context(), "sse: collect stats failed",
					slog.Any("error", err),
				)
				continue
			}

			data, err := json.Marshal(stats)
			if err != nil {
				continue
			}

			fmt.Fprintf(w, "data: %s\n\n", data)
			flusher.Flush()
		}
	}
}

// handleTasks returns paginated task list.
func (h *Handler) handleTasks(w http.ResponseWriter, r *http.Request) {
	queue := r.URL.Query().Get("queue")
	status := r.URL.Query().Get("status")
	cursor := r.URL.Query().Get("cursor")

	tasks, nextCursor, err := h.storage.ListTasks(r.Context(), queue, "", domain.TaskStatus(status), cursor, 50)
	if err != nil {
		http.Error(w, fmt.Sprintf(`{"error":"%s"}`, err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
		"tasks":       tasks,
		"next_cursor": nextCursor,
	})
}

// collectStats gathers queue statistics from storage.
func (h *Handler) collectStats(ctx context.Context) (*QueueStats, error) {
	stats := &QueueStats{
		UpdatedAt: time.Now(),
	}

	statuses := []domain.TaskStatus{
		domain.TaskStatusPending,
		domain.TaskStatusActive,
		domain.TaskStatusFailed,
		domain.TaskStatusDead,
	}

	counts := make(map[domain.TaskStatus]int)
	for _, s := range statuses {
		tasks, _, err := h.storage.ListTasks(ctx, "", "", s, "", 1000)
		if err != nil {
			return nil, fmt.Errorf("count %s tasks: %w", s, err)
		}
		counts[s] = len(tasks)
	}

	stats.TotalTasks = counts[domain.TaskStatusPending] + counts[domain.TaskStatusActive] +
		counts[domain.TaskStatusFailed] + counts[domain.TaskStatusDead]
	stats.ActiveTasks = counts[domain.TaskStatusActive]
	stats.FailedTasks = counts[domain.TaskStatusFailed]
	stats.DeadTasks = counts[domain.TaskStatusDead]

	stats.Queues = []QueueInfo{
		{
			Name:    "default",
			Pending: counts[domain.TaskStatusPending],
			Active:  counts[domain.TaskStatusActive],
			Failed:  counts[domain.TaskStatusFailed],
			Dead:    counts[domain.TaskStatusDead],
		},
	}

	return stats, nil
}
