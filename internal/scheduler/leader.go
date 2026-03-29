package scheduler

import (
	"context"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"
)

// LeaderElector uses a Redis distributed lock to ensure only one scheduler
// instance runs cron jobs at a time.
type LeaderElector struct {
	client   *redis.Client
	logger   *slog.Logger
	key      string
	id       string
	ttl      time.Duration
	isLeader bool
	closed   chan struct{}
}

// LeaderOption configures the LeaderElector.
type LeaderOption func(*LeaderElector)

// WithLeaderTTL sets the lock TTL. The leader must renew before this expires.
func WithLeaderTTL(d time.Duration) LeaderOption {
	return func(l *LeaderElector) { l.ttl = d }
}

// WithLeaderKey sets the Redis key used for the distributed lock.
func WithLeaderKey(key string) LeaderOption {
	return func(l *LeaderElector) { l.key = key }
}

// NewLeaderElector creates a new leader elector.
func NewLeaderElector(client *redis.Client, instanceID string, logger *slog.Logger, opts ...LeaderOption) *LeaderElector {
	l := &LeaderElector{
		client: client,
		logger: logger,
		key:    "gotaskq:leader:scheduler",
		id:     instanceID,
		ttl:    15 * time.Second,
		closed: make(chan struct{}),
	}
	for _, opt := range opts {
		opt(l)
	}
	return l
}

// IsLeader returns whether this instance currently holds the leader lock.
func (l *LeaderElector) IsLeader() bool {
	return l.isLeader
}

// Start begins the leader election loop. It tries to acquire the lock
// and renews it periodically.
func (l *LeaderElector) Start(ctx context.Context) {
	go l.run(ctx)
}

// Shutdown releases the leader lock if held.
func (l *LeaderElector) Shutdown(ctx context.Context) error {
	close(l.closed)
	if l.isLeader {
		// Release the lock only if we still own it.
		script := `if redis.call("get", KEYS[1]) == ARGV[1] then return redis.call("del", KEYS[1]) else return 0 end`
		if err := l.client.Eval(ctx, script, []string{l.key}, l.id).Err(); err != nil {
			l.logger.Warn("failed to release leader lock", slog.Any("error", err))
		}
		l.isLeader = false
	}
	return nil
}

func (l *LeaderElector) run(ctx context.Context) {
	ticker := time.NewTicker(l.ttl / 3)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-l.closed:
			return
		case <-ticker.C:
			l.tryAcquireOrRenew(ctx)
		}
	}
}

func (l *LeaderElector) tryAcquireOrRenew(ctx context.Context) {
	if l.isLeader {
		// Renew: extend TTL only if we still own the lock.
		script := `if redis.call("get", KEYS[1]) == ARGV[1] then return redis.call("pexpire", KEYS[1], ARGV[2]) else return 0 end`
		result, err := l.client.Eval(ctx, script, []string{l.key}, l.id, l.ttl.Milliseconds()).Int64()
		if err != nil || result == 0 {
			l.isLeader = false
			l.logger.Warn("lost leader lock", slog.String("instance_id", l.id))
		}
		return
	}

	// Try to acquire.
	acquired, err := l.client.SetNX(ctx, l.key, l.id, l.ttl).Result()
	if err != nil {
		l.logger.Debug("leader election attempt failed", slog.Any("error", err))
		return
	}
	if acquired {
		l.isLeader = true
		l.logger.Info("acquired leader lock", slog.String("instance_id", l.id))
	}
}