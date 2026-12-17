package ingestion

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/harryt05/SentinelCore/internal/event"
)

func TestConcurrentEventDelivery(t *testing.T) {
	const producerCount = 20
	const workerCount = 8
	const eventsPerProducer = 1000
	const totalEvents = producerCount * eventsPerProducer

	pipeline := NewPipeline(100)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		10*time.Second,
	)
	defer cancel()

	submitted := make(map[string]bool)
	processed := make(map[string]int)

	var submittedMu sync.Mutex
	var processedMu sync.Mutex

	handler := func(
		ctx context.Context,
		e event.SecurityEvent,
	) error {
		processedMu.Lock()
		processed[e.ID]++
		processedMu.Unlock()

		return nil
	}

	workers := pipeline.StartWorkers(ctx, workerCount, handler)

	var producerWG sync.WaitGroup

	for i := 0; i < producerCount; i++ {
		producerWG.Add(1)

		go func() {
			defer producerWG.Done()

			for j := 0; j < eventsPerProducer; j++ {
				e := event.NewSecurityEvent(
					event.AuthenticationFailure,
					event.Honeypot,
					"stress-test-host",
					"Simulated security event",
				)

				if err := pipeline.Submit(ctx, e); err != nil {
					t.Errorf("Submission failed: %v", err)
					return
				}

				submittedMu.Lock()
				submitted[e.ID] = true
				submittedMu.Unlock()
			}
		}()
	}

	producerWG.Wait()

	pipeline.Close()
	workers.Wait()

	if len(submitted) != totalEvents {
		t.Errorf(
			"Expected %d unique submissions, got %d",
			totalEvents,
			len(submitted),
		)
	}

	if len(processed) != len(submitted) {
		t.Errorf(
			"Submitted %d unique events but processed %d",
			len(submitted),
			len(processed),
		)
	}

	for id := range submitted {
		if processed[id] != 1 {
			t.Errorf(
				"Event %s processed %d times",
				id,
				processed[id],
			)
		}
	}

	for id := range processed {
		if !submitted[id] {
			t.Errorf("Unexpected processed event: %s", id)
		}
	}

	stats := pipeline.Stats()

	if stats.Submitted != totalEvents ||
		stats.Processed != totalEvents ||
		stats.Failed != 0 ||
		stats.Rejected != 0 ||
		stats.Cancelled != 0 ||
		stats.QueueSize != 0 {
		t.Errorf("Unexpected pipeline statistics: %+v", stats)
	}
}

func TestConcurrentShutdown(t *testing.T) {
	pipeline := NewPipeline(10)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	var wg sync.WaitGroup

	start := make(chan struct{})

	// Concurrent producers
	for i := 0; i < 20; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			<-start

			for j := 0; j < 100; j++ {
				e := event.NewSecurityEvent(
					event.AuthenticationFailure,
					event.Honeypot,
					"shutdown-test-host",
					"Simulated security event",
				)

				err := pipeline.Submit(ctx, e)

				if errors.Is(err, ErrPipelineClosed) {
					return
				}

				if err != nil {
					t.Errorf("Unexpected submission error: %v", err)
					return
				}
			}
		}()
	}

	// Concurrent shutdown requests
	for i := 0; i < 10; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			<-start
			pipeline.Close()
		}()
	}

	close(start)

	completed := make(chan struct{})

	go func() {
		wg.Wait()
		close(completed)
	}()

	select {
	case <-completed:
	case <-ctx.Done():
		t.Fatal("Concurrent shutdown timed out")
	}

	stats := pipeline.Stats()

	if stats.Submitted != uint64(stats.QueueSize) {
		t.Errorf("Unexpected pipeline statistics: %+v", stats)
	}

	if stats.Rejected == 0 {
		t.Error("Expected rejected submissions")
	}
}
