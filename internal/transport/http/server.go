// Package http implements the REST transport layer via grpc-gateway.
package http

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	pb "github.com/nurmeden/gotaskq/api/gen/go"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Server wraps an HTTP server that proxies REST requests to gRPC.
type Server struct {
	server  *http.Server
	logger  *slog.Logger
	mux     *runtime.ServeMux
	handler http.Handler
}

// ServerOption configures the HTTP Server.
type ServerOption func(*Server)

// WithHTTPLogger sets the structured logger.
func WithHTTPLogger(l *slog.Logger) ServerOption {
	return func(s *Server) { s.logger = l }
}

// WithHTTPMiddleware wraps the HTTP handler with middleware.
func WithHTTPMiddleware(mws ...func(http.Handler) http.Handler) ServerOption {
	return func(s *Server) {
		h := s.handler
		for i := len(mws) - 1; i >= 0; i-- {
			h = mws[i](h)
		}
		s.handler = h
	}
}

// NewServer creates a new HTTP REST gateway server.
func NewServer(grpcAddr, httpAddr string, opts ...ServerOption) (*Server, error) {
	mux := runtime.NewServeMux()

	grpcOpts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}

	if err := pb.RegisterTaskServiceHandlerFromEndpoint(
		context.Background(), mux, grpcAddr, grpcOpts,
	); err != nil {
		return nil, fmt.Errorf("register gateway: %w", err)
	}

	// Add health check endpoints directly.
	topMux := http.NewServeMux()
	topMux.HandleFunc("GET /healthz", healthHandler)
	topMux.HandleFunc("GET /readyz", readyHandler)
	topMux.Handle("/", mux)

	s := &Server{
		logger:  slog.Default(),
		mux:     mux,
		handler: topMux,
	}

	for _, opt := range opts {
		opt(s)
	}

	s.server = &http.Server{
		Addr:              httpAddr,
		Handler:           s.handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	return s, nil
}

// Serve starts the HTTP server.
func (s *Server) Serve() error {
	s.logger.Info("HTTP server starting", slog.String("addr", s.server.Addr))
	if err := s.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return fmt.Errorf("http serve: %w", err)
	}
	return nil
}

// Shutdown gracefully stops the HTTP server.
func (s *Server) Shutdown(ctx context.Context) error {
	return s.server.Shutdown(ctx)
}

func healthHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	fmt.Fprint(w, `{"status":"ok"}`)
}

func readyHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	fmt.Fprint(w, `{"status":"ready"}`)
}