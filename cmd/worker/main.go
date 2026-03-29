// Command worker starts a standalone worker process that consumes and
// processes tasks from the queue. Scales independently from the API server.
package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"

	"github.com/nurmeden/gotaskq/internal/broker"
	"github.com/nurmeden/gotaskq/internal/config"
	"github.com/nurmeden/gotaskq/internal/lifecycle"
	"github.com/nurmeden/gotaskq/internal/observability"
	"github.com/nurmeden/gotaskq/internal/worker"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
)

func main() {
	cfg, err := config.LoadFromEnv()
	if err != nil {
		slog.Error("failed to load config", slog.Any("error", err))
		os.Exit(1)
	}

	logger := observability.NewLogger(observability.LogConfig{
		Level:  cfg.Log.Level,
		Format: cfg.Log.Format,
	})

	// Tracing.
	ctx := context.Background()
	tracerCfg := observability.DefaultTracerConfig()
	shutdownTracer, err := observability.InitTracer(ctx, tracerCfg)
	if err != nil {
		logger.Warn("failed to init tracer, continuing without tracing", slog.Any("error", err))
	}

	// Metrics.
	reg := prometheus.NewRegistry()
	metrics := observability.NewMetrics(reg)

	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	metricsServer := &http.Server{Addr: ":9091", Handler: metricsMux}
	go func() {
		logger.Info("metrics server starting", slog.String("addr", ":9091"))
		if err := metricsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("metrics server error", slog.Any("error", err))
		}
	}()

	// Redis broker.
	redisClient := redis.NewClient(&redis.Options{
		Addr:     cfg.Redis.Addr,
		Password: cfg.Redis.Password,
		DB:       cfg.Redis.DB,
	})

	redisBroker := broker.NewRedisBroker(redisClient,
		broker.WithLogger(logger),
		broker.WithVisibilityTimeout(cfg.Worker.VisibilityTimeout),
	)

	// Handler registry — register your task handlers here.
	registry := worker.NewRegistry()

	// Worker pool with full observability middleware.
	pool := worker.NewPool(redisBroker, registry,
		worker.WithConcurrency(cfg.Worker.Concurrency),
		worker.WithQueue(cfg.Worker.Queue),
		worker.WithPoolLogger(logger),
		worker.WithMiddleware(worker.Chain(
			worker.WithRecovery(),
			worker.WithTracing(),
			worker.WithPrometheusMetrics(metrics),
			worker.WithLogging(logger),
			worker.WithTimeout(cfg.Worker.DefaultTimeout),
		)),
	)

	metrics.WorkerPoolCapacity.Set(float64(cfg.Worker.Concurrency))

	// Lifecycle.
	app := lifecycle.New(
		lifecycle.WithGracePeriod(cfg.Worker.ShutdownTimeout),
		lifecycle.WithAppLogger(logger),
	)

	app.Add("worker", pool, lifecycle.PhaseMain)
	app.Add("redis", redisBroker, lifecycle.PhaseInfra)

	// Start worker.
	pool.Start(ctx)

	logger.Info("worker started",
		slog.Int("concurrency", cfg.Worker.Concurrency),
		slog.String("queue", cfg.Worker.Queue),
	)

	if err := app.Run(ctx); err != nil {
		logger.Error("shutdown error", slog.Any("error", err))
		os.Exit(1)
	}

	if shutdownTracer != nil {
		if err := shutdownTracer(context.Background()); err != nil {
			logger.Error("tracer shutdown error", slog.Any("error", err))
		}
	}
}