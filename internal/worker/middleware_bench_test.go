package worker

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/nurmeden/gotaskq/internal/domain"
)

func BenchmarkChain_ThreeMiddleware(b *testing.B) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	handler := Chain(
		WithLogging(logger),
		WithRecovery(),
		WithTimeout(5*time.Second),
	)(func(_ context.Context, _ *domain.Task) error {
		return nil
	})

	task := &domain.Task{
		ID:   "bench-task",
		Type: "bench_type",
	}
	ctx := context.Background()

	b.ResetTimer()
	for range b.N {
		if err := handler(ctx, task); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkWithRecovery_NoPanic(b *testing.B) {
	handler := WithRecovery()(func(_ context.Context, _ *domain.Task) error {
		return nil
	})

	task := &domain.Task{ID: "bench", Type: "test"}
	ctx := context.Background()

	b.ResetTimer()
	for range b.N {
		_ = handler(ctx, task)
	}
}