package ingestion

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/harryt05/SentinelCore/internal/event"
)

func TestInitialStats(t *testing.T) {
	pipeline := NewPipeline(10)
	defer pipeline.Close()

	expected := PipelineStats{
		QueueCapacity: 10,
	}

	actual := pipeline.Stats()

	if actual != expected {
		t.Errorf("Expected %+v, got %+v", expected, actual)
	}
}

func TestSubmissionStats(t *testing.T) {
	pipeline := NewPipeline(2)
	defer pipeline.Close()

	ctx := context.Background()

	e := event.NewSecurityEvent(
		event.AuthenticationFailure,
		event.Honeypot,
		"host-01",
		"Failed login",
	)

	// Successful submission
	if err := pipeline.Submit(ctx, e); err != nil {
		t.Fatal(err)
	}

	// Invalid event
	if err := pipeline.Submit(ctx, event.SecurityEvent{}); err == nil {
		t.Fatal("Expected invalid event error")
	}

	// Cancelled submission
	cancelledCtx, cancel := context.WithCancel(ctx)
	cancel()

	if err := pipeline.Submit(cancelledCtx, e); !errors.Is(err, context.Canceled) {
		t.Fatalf("Expected cancellation error, got %v", err)
	}

	// Submission after closure
	pipeline.Close()

	if err := pipeline.Submit(ctx, e); !errors.Is(err, ErrPipelineClosed) {
		t.Fatalf("Expected pipeline closed error, got %v", err)
	}

	expected := PipelineStats{
		Submitted:     1,
		Rejected:      2,
		Cancelled:     1,
		QueueSize:     1,
		QueueCapacity: 2,
	}

	actual := pipeline.Stats()

	if actual != expected {
		t.Errorf("Expected %+v, got %+v", expected, actual)
	}
}

func TestProcessingStats(t *testing.T) {
	pipeline := NewPipeline(10)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	handler := func(
		ctx context.Context,
		e event.SecurityEvent,
	) error {
		if e.Type == event.AuthenticationFailure {
			return errors.New("simulated processing failure")
		}

		return nil
	}

	workers := pipeline.StartWorkers(ctx, 4, handler)

	defer func() {
		cancel()
		pipeline.Close()
		workers.Wait()
	}()

	for i := 0; i < 100; i++ {
		eventType := event.AuthenticationSuccess

		if i%2 == 0 {
			eventType = event.AuthenticationFailure
		}

		e := event.NewSecurityEvent(
			eventType,
			event.Honeypot,
			"host-01",
			"Simulated authentication event",
		)

		if err := pipeline.Submit(ctx, e); err != nil {
			t.Fatal(err)
		}
	}

	pipeline.Close()
	workers.Wait()

	expected := PipelineStats{
		Submitted:     100,
		Processed:     50,
		Failed:        50,
		QueueSize:     0,
		QueueCapacity: 10,
	}

	actual := pipeline.Stats()

	if actual != expected {
		t.Errorf("Expected %+v, got %+v", expected, actual)
	}
}
