// Command gotaskq starts the API server that accepts task submissions
// and serves the REST/gRPC API.
package main

import (
	"context"
	"database/sql"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/nurmeden/gotaskq/internal/broker"
	"github.com/nurmeden/gotaskq/internal/config"
	"github.com/nurmeden/gotaskq/internal/lifecycle"
	"github.com/nurmeden/gotaskq/internal/observability"
	"github.com/nurmeden/gotaskq/internal/scheduler"
	"github.com/nurmeden/gotaskq/internal/storage"
	grpctransport "github.com/nurmeden/gotaskq/internal/transport/grpc"
	httptransport "github.com/nurmeden/gotaskq/internal/transport/http"
	"github.com/nurmeden/gotaskq/internal/usecase"

	_ "github.com/lib/pq"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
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

	// Metrics HTTP endpoint on a separate port.
	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	metricsServer := &http.Server{Addr: ":9090", Handler: metricsMux}
	go func() {
		logger.Info("metrics server starting", slog.String("addr", ":9090"))
		if err := metricsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("metrics server error", slog.Any("error", err))
		}
	}()

	// Infrastructure.
	redisClient := redis.NewClient(&redis.Options{
		Addr:     cfg.Redis.Addr,
		Password: cfg.Redis.Password,
		DB:       cfg.Redis.DB,
	})

	db, err := sql.Open("postgres", cfg.Postgres.DSN)
	if err != nil {
		logger.Error("failed to open database", slog.Any("error", err))
		os.Exit(1)
	}
	db.SetMaxOpenConns(cfg.Postgres.MaxOpenConns)
	db.SetMaxIdleConns(cfg.Postgres.MaxIdleConns)
	db.SetConnMaxLifetime(cfg.Postgres.ConnMaxLifetime)

	// Domain implementations.
	redisBroker := broker.NewRedisBroker(redisClient,
		broker.WithLogger(logger),
		broker.WithVisibilityTimeout(cfg.Worker.VisibilityTimeout),
	)
	pgStorage := storage.NewPostgresStorage(db,
		storage.WithStorageLogger(logger),
	)

	// Use cases.
	enqueueUC := usecase.NewEnqueueUseCase(redisBroker, pgStorage, logger)
	retryUC := usecase.NewRetryUseCase(redisBroker, pgStorage, logger)

	// gRPC server.
	grpcServer := grpctransport.NewServer(
		enqueueUC, retryUC, pgStorage,
		grpctransport.WithServerLogger(logger),
		grpctransport.WithInterceptors(
			[]grpc.UnaryServerInterceptor{
				grpctransport.RequestIDInterceptor(),
				grpctransport.RecoveryInterceptor(logger),
				grpctransport.LoggingInterceptor(logger),
			},
			nil,
		),
	)

	// HTTP gateway.
	httpServer, err := httptransport.NewServer(cfg.Server.GRPCAddr, cfg.Server.HTTPAddr,
		httptransport.WithHTTPLogger(logger),
		httptransport.WithHTTPMiddleware(
			httptransport.RequestID,
			httptransport.Logging(logger),
			httptransport.RateLimiter(100, 200),
		),
	)
	if err != nil {
		logger.Error("failed to create HTTP server", slog.Any("error", err))
		os.Exit(1)
	}

	// Scheduler.
	cronScheduler := scheduler.NewCronScheduler(redisBroker, logger)
	instanceID := "server-" + time.Now().Format("20060102-150405")
	leaderElector := scheduler.NewLeaderElector(redisClient, instanceID, logger)

	delayedScanner := scheduler.NewDelayedScanner(redisClient, redisBroker, logger,
		scheduler.WithQueues("default", "critical"),
	)

	// Lifecycle.
	app := lifecycle.New(
		lifecycle.WithGracePeriod(cfg.Worker.ShutdownTimeout),
		lifecycle.WithAppLogger(logger),
	)

	app.Add("http", httpServer, lifecycle.PhaseLast)
	app.Add("grpc", grpcServer, lifecycle.PhaseLast)
	app.Add("cron", cronScheduler, lifecycle.PhaseMain)
	app.Add("delayed", delayedScanner, lifecycle.PhaseMain)
	app.Add("leader", leaderElector, lifecycle.PhaseMain)
	app.Add("redis", redisBroker, lifecycle.PhaseInfra)
	app.Add("postgres", pgStorage, lifecycle.PhaseInfra)

	// Start services.
	leaderElector.Start(ctx)
	cronScheduler.Start()
	delayedScanner.Start(ctx)

	go func() {
		if err := grpcServer.Serve(cfg.Server.GRPCAddr); err != nil {
			logger.Error("gRPC server error", slog.Any("error", err))
		}
	}()

	go func() {
		if err := httpServer.Serve(); err != nil {
			logger.Error("HTTP server error", slog.Any("error", err))
		}
	}()

	logger.Info("gotaskq server started",
		slog.String("grpc", cfg.Server.GRPCAddr),
		slog.String("http", cfg.Server.HTTPAddr),
	)

	if err := app.Run(ctx); err != nil {
		logger.Error("shutdown error", slog.Any("error", err))
		os.Exit(1)
	}

	// Cleanup tracing.
	if shutdownTracer != nil {
		if err := shutdownTracer(context.Background()); err != nil {
			logger.Error("tracer shutdown error", slog.Any("error", err))
		}
	}

	// suppress unused warnings for metrics — wired via middleware in worker
	_ = metrics
}