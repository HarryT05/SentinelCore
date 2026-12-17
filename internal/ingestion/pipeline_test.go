package ingestion

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/harryt05/SentinelCore/internal/event"
)

func TestSubmitValidEvent(t *testing.T) {
	pipeline := NewPipeline(10)

	e := event.NewSecurityEvent(
		event.AuthenticationFailure,
		event.Honeypot,
		"host-01",
		"Failed SSH login",
	)

	if err := pipeline.Submit(context.Background(), e); err != nil {
		t.Fatalf("Failed to submit valid event: %v", err)
	}

	if len(pipeline.events) != 1 {
		t.Fatal("Expected one event in the pipeline")
	}

	received := <-pipeline.events

	if received.ID != e.ID {
		t.Error("Received incorrect event")
	}
}

func TestSubmitInvalidEvent(t *testing.T) {
	pipeline := NewPipeline(10)

	e := event.NewSecurityEvent(
		event.AuthenticationFailure,
		event.Honeypot,
		"host-01",
		"Failed SSH login",
	)

	e.Type = event.EventType("invalid")

	if err := pipeline.Submit(context.Background(), e); err == nil {
		t.Fatal("Expected invalid event to be rejected")
	}

	if len(pipeline.events) != 0 {
		t.Error("Invalid event entered the pipeline")
	}
}

func TestSubmitTimeout(t *testing.T) {
	pipeline := NewPipeline(1)

	e := event.NewSecurityEvent(
		event.AuthenticationFailure,
		event.Honeypot,
		"host-01",
		"Failed SSH login",
	)

	// Fill the pipeline's buffer.
	if err := pipeline.Submit(context.Background(), e); err != nil {
		t.Fatalf("Failed to submit first event: %v", err)
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		100*time.Millisecond,
	)
	defer cancel()

	// Attempt to submit another event.
	err := pipeline.Submit(ctx, e)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Expected deadline exceeded, got: %v", err)
	}

	if len(pipeline.events) != 1 {
		t.Error("Unexpected number of events in pipeline")
	}
}

func TestSubmitCancelled(t *testing.T) {
	pipeline := NewPipeline(1)

	e := event.NewSecurityEvent(
		event.AuthenticationFailure,
		event.Honeypot,
		"host-01",
		"Failed SSH login",
	)

	ctx, cancel := context.WithCancel(
		context.Background(),
	)

	cancel()

	err := pipeline.Submit(ctx, e)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Expected context cancelled, got: %v", err)
	}

	if len(pipeline.events) != 0 {
		t.Error("Cancelled event entered the pipeline")
	}
}

func TestReceiveEvent(t *testing.T) {
	pipeline := NewPipeline(10)

	e := event.NewSecurityEvent(
		event.AuthenticationFailure,
		event.Honeypot,
		"host-01",
		"Failed SSH login",
	)

	ctx := context.Background()

	if err := pipeline.Submit(ctx, e); err != nil {
		t.Fatalf("Failed to submit event: %v", err)
	}

	received, err := pipeline.Receive(ctx)

	if err != nil {
		t.Fatalf("Failed to receive event: %v", err)
	}

	if received.ID != e.ID {
		t.Error("Received incorrect event")
	}

	if len(pipeline.events) != 0 {
		t.Error("Event was not removed from queue")
	}
}

func TestReceiveFIFO(t *testing.T) {
	pipeline := NewPipeline(3)
	ctx := context.Background()

	events := []event.SecurityEvent{
		event.NewSecurityEvent(
			event.AuthenticationFailure,
			event.Honeypot,
			"host-01",
			"First event",
		),
		event.NewSecurityEvent(
			event.AuthenticationSuccess,
			event.Honeypot,
			"host-01",
			"Second event",
		),
		event.NewSecurityEvent(
			event.NetworkConnection,
			event.Network,
			"host-02",
			"Third event",
		),
	}

	for _, e := range events {
		if err := pipeline.Submit(ctx, e); err != nil {
			t.Fatalf("Failed to submit event: %v", err)
		}
	}

	for _, expected := range events {
		received, err := pipeline.Receive(ctx)

		if err != nil {
			t.Fatalf("Failed to receive event: %v", err)
		}

		if received.ID != expected.ID {
			t.Errorf(
				"Expected event %s, got %s",
				expected.ID,
				received.ID,
			)
		}
	}
}

func TestReceiveTimeout(t *testing.T) {
	pipeline := NewPipeline(10)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		100*time.Millisecond,
	)
	defer cancel()

	_, err := pipeline.Receive(ctx)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Expected deadline exceeded, got: %v", err)
	}
}

func TestReceiveCancelled(t *testing.T) {
	pipeline := NewPipeline(10)

	ctx, cancel := context.WithCancel(
		context.Background(),
	)

	cancel()

	_, err := pipeline.Receive(ctx)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Expected context cancelled, got: %v", err)
	}
}

func TestWorkerPool(t *testing.T) {
	pipeline := NewPipeline(10)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	const totalEvents = 100

	var processed atomic.Int64
	completed := make(chan struct{})

	handler := func(
		ctx context.Context,
		e event.SecurityEvent,
	) error {
		if processed.Add(1) == totalEvents {
			close(completed)
		}

		return nil
	}

	workers := pipeline.StartWorkers(ctx, 4, handler)

	defer func() {
		cancel()
		workers.Wait()
	}()

	for i := 0; i < totalEvents; i++ {
		e := event.NewSecurityEvent(
			event.AuthenticationFailure,
			event.Honeypot,
			"host-01",
			"Failed login",
		)

		if err := pipeline.Submit(ctx, e); err != nil {
			t.Fatalf("Failed to submit event: %v", err)
		}
	}

	select {
	case <-completed:
	case <-ctx.Done():
		t.Fatal("Timed out waiting for workers")
	}

	if processed.Load() != totalEvents {
		t.Errorf(
			"Expected %d processed events, got %d",
			totalEvents,
			processed.Load(),
		)
	}
}

func TestReceiveClosedPipeline(t *testing.T) {
	pipeline := NewPipeline(10)

	pipeline.Close()

	_, err := pipeline.Receive(context.Background())

	if !errors.Is(err, ErrPipelineClosed) {
		t.Fatalf("Expected pipeline closed error, got: %v", err)
	}
}

func TestReceiveBufferedEventsAfterClose(t *testing.T) {
	pipeline := NewPipeline(10)
	ctx := context.Background()

	e := event.NewSecurityEvent(
		event.AuthenticationFailure,
		event.Honeypot,
		"host-01",
		"Failed login",
	)

	if err := pipeline.Submit(ctx, e); err != nil {
		t.Fatalf("Failed to submit event: %v", err)
	}

	pipeline.Close()

	received, err := pipeline.Receive(ctx)

	if err != nil {
		t.Fatalf("Failed to receive buffered event: %v", err)
	}

	if received.ID != e.ID {
		t.Error("Received incorrect event")
	}

	_, err = pipeline.Receive(ctx)

	if !errors.Is(err, ErrPipelineClosed) {
		t.Fatalf("Expected pipeline closed error, got: %v", err)
	}
}

func TestSubmitAfterClose(t *testing.T) {
	pipeline := NewPipeline(10)

	pipeline.Close()

	e := event.NewSecurityEvent(
		event.AuthenticationFailure,
		event.Honeypot,
		"host-01",
		"Failed login",
	)

	err := pipeline.Submit(context.Background(), e)

	if !errors.Is(err, ErrPipelineClosed) {
		t.Fatalf("Expected pipeline closed error, got: %v", err)
	}
}

func TestCloseMultipleTimes(t *testing.T) {
	pipeline := NewPipeline(10)

	pipeline.Close()
	pipeline.Close()
	pipeline.Close()
}

func TestCloseWithFullQueue(t *testing.T) {
	pipeline := NewPipeline(1)

	e := event.NewSecurityEvent(
		event.AuthenticationFailure,
		event.Honeypot,
		"host-01",
		"Failed login",
	)

	if err := pipeline.Submit(context.Background(), e); err != nil {
		t.Fatal(err)
	}

	completed := make(chan error, 1)

	go func() {
		completed <- pipeline.Submit(context.Background(), e)
	}()

	closed := make(chan struct{})

	go func() {
		pipeline.Close()
		close(closed)
	}()

	select {
	case err := <-completed:
		if !errors.Is(err, ErrPipelineClosed) {
			t.Fatalf("Expected pipeline closed error, got: %v", err)
		}

	case <-time.After(time.Second):
		t.Fatal("Submission remained blocked")
	}

	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("Pipeline failed to close")
	}
}

func TestGracefulWorkerShutdown(t *testing.T) {
	pipeline := NewPipeline(10)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	const totalEvents = 1000

	var processed atomic.Int64

	handler := func(
		ctx context.Context,
		e event.SecurityEvent,
	) error {
		processed.Add(1)
		return nil
	}

	workers := pipeline.StartWorkers(ctx, 4, handler)

	defer func() {
		cancel()
		pipeline.Close()
		workers.Wait()
	}()

	for i := 0; i < totalEvents; i++ {
		e := event.NewSecurityEvent(
			event.AuthenticationFailure,
			event.Honeypot,
			"host-01",
			"Failed login",
		)

		if err := pipeline.Submit(ctx, e); err != nil {
			t.Fatalf("Failed to submit event: %v", err)
		}
	}

	pipeline.Close()

	completed := make(chan struct{})

	go func() {
		workers.Wait()
		close(completed)
	}()

	select {
	case <-completed:
	case <-ctx.Done():
		t.Fatal("Workers failed to terminate")
	}

	if processed.Load() != totalEvents {
		t.Errorf(
			"Expected %d processed events, got %d",
			totalEvents,
			processed.Load(),
		)
	}

	if len(pipeline.events) != 0 {
		t.Error("Events remain in the pipeline")
	}
}
