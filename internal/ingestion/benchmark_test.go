package ingestion

import (
	"context"
	"fmt"
	"testing"

	"github.com/harryt05/SentinelCore/internal/event"
)

func benchmarkPipeline(
	b *testing.B,
	workerCount int,
	bufferSize int,
) {
	ctx := context.Background()

	pipeline := NewPipeline(bufferSize)

	handler := func(
		ctx context.Context,
		e event.SecurityEvent,
	) error {
		return nil
	}

	workers := pipeline.StartWorkers(
		ctx,
		workerCount,
		handler,
	)

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		e := event.NewSecurityEvent(
			event.AuthenticationFailure,
			event.Honeypot,
			"benchmark-host",
			"Simulated security event",
		)

		if err := pipeline.Submit(ctx, e); err != nil {
			b.Fatal(err)
		}
	}

	pipeline.Close()
	workers.Wait()

	b.StopTimer()

	stats := pipeline.Stats()

	if stats.Processed != uint64(b.N) {
		b.Fatalf(
			"Expected %d processed events, got %d",
			b.N,
			stats.Processed,
		)
	}

	b.ReportMetric(
		float64(b.N)/b.Elapsed().Seconds(),
		"events/sec",
	)
}

func BenchmarkPipelineWorkers(b *testing.B) {
	workerCounts := []int{1, 2, 4, 8, 16}

	for _, count := range workerCounts {
		b.Run(
			fmt.Sprintf("Workers_%d", count),
			func(b *testing.B) {
				benchmarkPipeline(b, count, 100)
			},
		)
	}
}

func BenchmarkPipelineBuffers(b *testing.B) {
	bufferSizes := []int{0, 10, 100, 1000, 10000}

	for _, size := range bufferSizes {
		b.Run(
			fmt.Sprintf("Buffer_%d", size),
			func(b *testing.B) {
				benchmarkPipeline(b, 4, size)
			},
		)
	}
}
