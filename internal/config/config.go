// Package config provides application configuration loading from environment
// variables and YAML files.
package config

import (
	"fmt"
	"time"
)

// Config holds all application configuration.
type Config struct {
	Server   ServerConfig
	Worker   WorkerConfig
	Redis    RedisConfig
	Postgres PostgresConfig
	Log      LogConfig
}

// ServerConfig holds gRPC and HTTP server settings.
type ServerConfig struct {
	GRPCAddr string
	HTTPAddr string
}

// WorkerConfig holds worker pool settings.
type WorkerConfig struct {
	Concurrency       int
	Queue             string
	ShutdownTimeout   time.Duration
	DefaultTimeout    time.Duration
	VisibilityTimeout time.Duration
}

// RedisConfig holds Redis connection settings.
type RedisConfig struct {
	Addr     string
	Password string
	DB       int
}

// PostgresConfig holds PostgreSQL connection settings.
type PostgresConfig struct {
	DSN             string
	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxLifetime time.Duration
}

// LogConfig holds logging settings.
type LogConfig struct {
	Level  string
	Format string // "json" or "text"
}

// DefaultConfig returns a Config with sensible defaults for local development.
func DefaultConfig() Config {
	return Config{
		Server: ServerConfig{
			GRPCAddr: ":50051",
			HTTPAddr: ":8080",
		},
		Worker: WorkerConfig{
			Concurrency:       10,
			Queue:             "default",
			ShutdownTimeout:   30 * time.Second,
			DefaultTimeout:    5 * time.Minute,
			VisibilityTimeout: 30 * time.Second,
		},
		Redis: RedisConfig{
			Addr: "localhost:6379",
			DB:   0,
		},
		Postgres: PostgresConfig{
			DSN:             "postgres://gotaskq:gotaskq@localhost:5432/gotaskq?sslmode=disable",
			MaxOpenConns:    25,
			MaxIdleConns:    5,
			ConnMaxLifetime: 5 * time.Minute,
		},
		Log: LogConfig{
			Level:  "info",
			Format: "text",
		},
	}
}

// LoadFromEnv loads configuration from environment variables, falling back
// to defaults for unset values.
func LoadFromEnv() (Config, error) {
	cfg := DefaultConfig()

	if v := envStr("GOTASKQ_GRPC_ADDR"); v != "" {
		cfg.Server.GRPCAddr = v
	}
	if v := envStr("GOTASKQ_HTTP_ADDR"); v != "" {
		cfg.Server.HTTPAddr = v
	}
	if v := envInt("GOTASKQ_WORKER_CONCURRENCY"); v > 0 {
		cfg.Worker.Concurrency = v
	}
	if v := envStr("GOTASKQ_WORKER_QUEUE"); v != "" {
		cfg.Worker.Queue = v
	}
	if v := envStr("GOTASKQ_REDIS_ADDR"); v != "" {
		cfg.Redis.Addr = v
	}
	if v := envStr("GOTASKQ_REDIS_PASSWORD"); v != "" {
		cfg.Redis.Password = v
	}
	if v := envInt("GOTASKQ_REDIS_DB"); v >= 0 {
		cfg.Redis.DB = v
	}
	if v := envStr("GOTASKQ_POSTGRES_DSN"); v != "" {
		cfg.Postgres.DSN = v
	}
	if v := envStr("GOTASKQ_LOG_LEVEL"); v != "" {
		cfg.Log.Level = v
	}
	if v := envStr("GOTASKQ_LOG_FORMAT"); v != "" {
		cfg.Log.Format = v
	}

	if err := cfg.validate(); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

func (c Config) validate() error {
	if c.Server.GRPCAddr == "" {
		return fmt.Errorf("gRPC address is required")
	}
	if c.Server.HTTPAddr == "" {
		return fmt.Errorf("HTTP address is required")
	}
	if c.Worker.Concurrency <= 0 {
		return fmt.Errorf("worker concurrency must be positive")
	}
	if c.Redis.Addr == "" {
		return fmt.Errorf("redis address is required")
	}
	if c.Postgres.DSN == "" {
		return fmt.Errorf("postgres DSN is required")
	}
	return nil
}