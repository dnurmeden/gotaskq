# GoTaskQ

Production-grade distributed task queue for Go. Analogue of Celery/Sidekiq for the Go ecosystem.

## Features

- **Priority queues** — 4 levels (low, default, high, critical) with weighted dequeue
- **At-least-once delivery** — BRPOPLPUSH + visibility timeout, handlers must be idempotent
- **Type-safe handlers** — Go generics for compile-time payload type safety
- **Retry with backoff** — exponential backoff with full jitter, dead-letter queue
- **Circuit breaker** — per-handler-type circuit breaking to prevent cascade failures
- **Delayed tasks** — schedule tasks for future execution via Redis ZSET
- **Cron scheduling** — periodic task creation with cron expressions
- **Leader election** — Redis distributed lock ensures single scheduler instance
- **gRPC + REST API** — submit, track, retry, cancel tasks via gRPC or REST (grpc-gateway)
- **Real-time dashboard** — embedded web UI with Server-Sent Events
- **Observability** — Prometheus metrics, OpenTelemetry tracing, structured logging (slog)
- **Graceful shutdown** — phased lifecycle management with configurable grace period

## Architecture

Clean Architecture with 4 layers. Dependencies point inward only.

```
┌─────────────────────────────────────────────────────┐
│                    Transport                         │
│         gRPC  ·  REST  ·  Dashboard                  │
├─────────────────────────────────────────────────────┤
│                    Use Cases                         │
│    Enqueue  ·  Process  ·  Retry  ·  Schedule        │
├─────────────────────────────────────────────────────┤
│                     Domain                           │
│   Task  ·  Result  ·  Broker  ·  Storage  ·  Errors  │
├─────────────────────────────────────────────────────┤
│                 Infrastructure                       │
│      Redis Broker  ·  PostgreSQL Storage             │
│    Scheduler  ·  Worker Pool  ·  Observability       │
└─────────────────────────────────────────────────────┘
```

## Quick Start

### Prerequisites

- Go 1.22+
- Docker & Docker Compose

### 1. Start infrastructure

```bash
cd deployments
docker compose up -d redis postgres
```

### 2. Apply migrations

```bash
psql "postgres://gotaskq:gotaskq@localhost:5432/gotaskq?sslmode=disable" \
  -f migrations/000001_init.up.sql
```

### 3. Run the API server

```bash
go run ./cmd/gotaskq
```

Server starts on:
- gRPC: `:50051`
- REST: `:8080`
- Metrics: `:9090/metrics`
- Dashboard: `:8080/dashboard/`

### 4. Run a worker

```bash
go run ./cmd/worker
```

### 5. Submit a task

```bash
curl -X POST http://localhost:8080/api/v1/tasks \
  -H "Content-Type: application/json" \
  -d '{
    "type": "send_email",
    "payload": {"to": "user@example.com", "subject": "Hello"},
    "queue": "default",
    "priority": 3,
    "max_retries": 3
  }'
```

### 6. Check task status

```bash
curl http://localhost:8080/api/v1/tasks/{task_id}
```

## Full Stack (Docker Compose)

Start everything — Redis, PostgreSQL, Prometheus, Grafana, Jaeger, server, worker:

```bash
cd deployments
docker compose up -d
```

| Service    | URL                          |
|------------|------------------------------|
| REST API   | http://localhost:8080         |
| Dashboard  | http://localhost:8080/dashboard/ |
| Grafana    | http://localhost:3000         |
| Jaeger UI  | http://localhost:16686        |
| Prometheus | http://localhost:9090         |

Grafana credentials: `admin` / `admin`

## Registering Task Handlers

```go
package main

import (
    "context"
    "fmt"

    "github.com/nurmeden/gotaskq/internal/worker"
)

type EmailPayload struct {
    To      string `json:"to"`
    Subject string `json:"subject"`
    Body    string `json:"body"`
}

func main() {
    registry := worker.NewRegistry()

    // Type-safe handler — payload is deserialized automatically
    worker.Register[EmailPayload](registry, "send_email",
        func(ctx context.Context, p EmailPayload) error {
            fmt.Printf("Sending email to %s: %s\n", p.To, p.Subject)
            return nil
        },
    )

    // Use registry when creating the worker pool
    // pool := worker.NewPool(broker, registry, ...)
}
```

## Task Builder

```go
task, err := domain.NewTask("send_email", payload).
    Priority(domain.PriorityCritical).
    MaxRetries(3).
    Timeout(30 * time.Second).
    Delay(1 * time.Hour).
    Queue("critical").
    Unique(24 * time.Hour).
    Build()
```

## Middleware

```go
pool := worker.NewPool(broker, registry,
    worker.WithConcurrency(20),
    worker.WithQueue("default"),
    worker.WithMiddleware(worker.Chain(
        worker.WithRecovery(),
        worker.WithTracing(),
        worker.WithPrometheusMetrics(metrics),
        worker.WithLogging(logger),
        worker.WithTimeout(5 * time.Minute),
        worker.WithCircuitBreaker(cbRegistry),
        worker.WithRetry(worker.DefaultRetryPolicy()),
    )),
)
```

## Configuration

All settings via environment variables:

| Variable | Default | Description |
|----------|---------|-------------|
| `GOTASKQ_GRPC_ADDR` | `:50051` | gRPC listen address |
| `GOTASKQ_HTTP_ADDR` | `:8080` | HTTP listen address |
| `GOTASKQ_REDIS_ADDR` | `localhost:6379` | Redis address |
| `GOTASKQ_REDIS_PASSWORD` | _(empty)_ | Redis password |
| `GOTASKQ_REDIS_DB` | `0` | Redis database number |
| `GOTASKQ_POSTGRES_DSN` | `postgres://gotaskq:gotaskq@localhost:5432/gotaskq?sslmode=disable` | PostgreSQL connection string |
| `GOTASKQ_WORKER_CONCURRENCY` | `10` | Number of concurrent workers |
| `GOTASKQ_WORKER_QUEUE` | `default` | Queue to consume from |
| `GOTASKQ_LOG_LEVEL` | `info` | Log level (debug, info, warn, error) |
| `GOTASKQ_LOG_FORMAT` | `text` | Log format (text, json) |

## API

### gRPC

Service definition in `api/proto/service.proto`:

| RPC | Description |
|-----|-------------|
| `SubmitTask` | Submit a new task for processing |
| `GetTask` | Get task by ID |
| `GetTaskResult` | Get result of a completed task |
| `ListTasks` | List tasks with filtering and cursor pagination |
| `CancelTask` | Cancel a pending task |
| `RetryTask` | Re-enqueue a failed/dead task |

### REST (via grpc-gateway)

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/api/v1/tasks` | Submit task |
| `GET` | `/api/v1/tasks/{task_id}` | Get task |
| `GET` | `/api/v1/tasks/{task_id}/result` | Get result |
| `GET` | `/api/v1/tasks` | List tasks |
| `POST` | `/api/v1/tasks/{task_id}/cancel` | Cancel task |
| `POST` | `/api/v1/tasks/{task_id}/retry` | Retry task |
| `GET` | `/healthz` | Liveness probe |
| `GET` | `/readyz` | Readiness probe |

## Metrics

Prometheus metrics exposed on `:9090/metrics` (server) and `:9091/metrics` (worker):

| Metric | Type | Description |
|--------|------|-------------|
| `gotaskq_broker_tasks_enqueued_total` | counter | Tasks enqueued |
| `gotaskq_broker_tasks_dequeued_total` | counter | Tasks dequeued |
| `gotaskq_broker_queue_depth` | gauge | Current queue depth |
| `gotaskq_worker_task_duration_seconds` | histogram | Task processing duration |
| `gotaskq_worker_tasks_processed_total` | counter | Tasks processed |
| `gotaskq_worker_tasks_failed_total` | counter | Tasks failed |
| `gotaskq_worker_tasks_dead_total` | counter | Tasks moved to dead-letter |
| `gotaskq_worker_pool_active` | gauge | Active worker goroutines |
| `gotaskq_worker_circuit_breaker_state` | gauge | Circuit breaker state (0=closed, 1=open) |

## Benchmarks

```
goos: linux
goarch: amd64
cpu: 12th Gen Intel(R) Core(TM) i7-1260P

BenchmarkNewTask_Build-16             442341    2919 ns/op    568 B/op    9 allocs/op
BenchmarkNewTask_BuildMinimal-16      620182    2185 ns/op    472 B/op    8 allocs/op
BenchmarkGenerateID-16                616448    1700 ns/op    184 B/op    7 allocs/op
BenchmarkRegistry_Get-16            28548421      41 ns/op      0 B/op    0 allocs/op
BenchmarkTypedHandler_Execute-16      895226    1572 ns/op    272 B/op    7 allocs/op
BenchmarkChain_ThreeMiddleware-16     274957    4794 ns/op    512 B/op    9 allocs/op
BenchmarkWithRecovery_NoPanic-16   135588924       8 ns/op      0 B/op    0 allocs/op
BenchmarkRetryPolicy_Backoff-16     30350809      36 ns/op      0 B/op    0 allocs/op
```

## Project Structure

```
cmd/
  gotaskq/          # API server binary
  worker/           # Standalone worker binary
internal/
  domain/           # Entities, interfaces, errors (zero deps)
  usecase/          # Business logic
  broker/           # Redis broker implementation
  storage/          # PostgreSQL repository
  worker/           # Worker pool, handlers, middleware, retry, circuit breaker
  scheduler/        # Cron, delayed tasks, leader election
  transport/
    grpc/           # gRPC server + interceptors
    http/           # REST gateway + middleware + health
  dashboard/        # Web UI with SSE (embed.FS)
  observability/    # Prometheus, OpenTelemetry, slog
  lifecycle/        # Phased graceful shutdown
  config/           # Environment-based configuration
api/
  proto/            # Protobuf definitions
  gen/go/           # Generated Go code
migrations/         # PostgreSQL migrations
deployments/        # Docker Compose, Prometheus, Grafana
```

## Development

```bash
make build          # Build all binaries
make test           # Run tests
make test-race      # Run tests with race detector
make lint           # Run golangci-lint
make bench          # Run benchmarks
make proto          # Regenerate protobuf code
make vet            # Run go vet
make check          # Run all checks (build + vet + test-race + lint)
```

## Tech Stack

- **Go 1.22+** with generics, log/slog, range-over-func
- **Redis 7** — priority queues, pub/sub, distributed locks, delayed tasks (ZSET)
- **PostgreSQL 16** — task persistence, result storage, audit log
- **gRPC + grpc-gateway** — API layer
- **Prometheus** — metrics
- **OpenTelemetry** — distributed tracing
- **Jaeger** — trace visualization
- **Grafana** — dashboards (auto-provisioned)
- **Docker Compose** — local development stack

## License

MIT