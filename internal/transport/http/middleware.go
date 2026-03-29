package http

import (
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/nurmeden/gotaskq/internal/domain"
)

// RequestID adds a unique request ID to every request via X-Request-ID header.
func RequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestID := r.Header.Get("X-Request-ID")
		if requestID == "" {
			requestID = domain.GenerateID()
		}
		w.Header().Set("X-Request-ID", requestID)
		next.ServeHTTP(w, r)
	})
}

// Logging logs HTTP request details.
func Logging(logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
			next.ServeHTTP(sw, r)

			logger.Info("http request",
				slog.String("method", r.Method),
				slog.String("path", r.URL.Path),
				slog.Int("status", sw.status),
				slog.Duration("duration", time.Since(start)),
				slog.String("request_id", w.Header().Get("X-Request-ID")),
			)
		})
	}
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

// RateLimiter implements a simple token bucket rate limiter per IP.
func RateLimiter(rps int, burst int) func(http.Handler) http.Handler {
	type visitor struct {
		tokens    float64
		lastSeen  time.Time
		maxTokens float64
		rate      float64
	}

	var mu sync.Mutex
	visitors := make(map[string]*visitor)

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ip := r.RemoteAddr

			mu.Lock()
			v, exists := visitors[ip]
			if !exists {
				v = &visitor{
					tokens:    float64(burst),
					lastSeen:  time.Now(),
					maxTokens: float64(burst),
					rate:      float64(rps),
				}
				visitors[ip] = v
			}

			now := time.Now()
			elapsed := now.Sub(v.lastSeen).Seconds()
			v.tokens += elapsed * v.rate
			if v.tokens > v.maxTokens {
				v.tokens = v.maxTokens
			}
			v.lastSeen = now

			if v.tokens < 1 {
				mu.Unlock()
				http.Error(w, `{"error":"rate limit exceeded"}`, http.StatusTooManyRequests)
				return
			}

			v.tokens--
			mu.Unlock()

			next.ServeHTTP(w, r)
		})
	}
}