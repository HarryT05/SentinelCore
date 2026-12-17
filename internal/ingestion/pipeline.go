package ingestion

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/harryt05/SentinelCore/internal/event"
)

var ErrPipelineClosed = errors.New("pipeline is closed")

type Pipeline struct {
	events chan event.SecurityEvent

	mu          sync.Mutex
	closed      bool
	submissions sync.WaitGroup
	closeOnce   sync.Once
	shutdown    chan struct{}

	counters pipelineCounters
}

func NewPipeline(bufferSize int) *Pipeline {
	return &Pipeline{
		events:   make(chan event.SecurityEvent, bufferSize),
		shutdown: make(chan struct{}),
	}
}

func (p *Pipeline) Submit(ctx context.Context, e event.SecurityEvent) error {
	if err := e.Validate(); err != nil {
		p.counters.rejected.Add(1)
		return fmt.Errorf("event rejected: %w", err)
	}

	if err := ctx.Err(); err != nil {
		p.counters.cancelled.Add(1)
		return fmt.Errorf("submission cancelled: %w", err)
	}

	p.mu.Lock()

	if p.closed {
		p.mu.Unlock()
		p.counters.rejected.Add(1)
		return ErrPipelineClosed
	}

	p.submissions.Add(1)

	p.mu.Unlock()

	defer p.submissions.Done()

	select {
	case p.events <- e:
		p.counters.submitted.Add(1)
		return nil

	case <-ctx.Done():
		p.counters.cancelled.Add(1)
		return fmt.Errorf("submission cancelled: %w", ctx.Err())

	case <-p.shutdown:
		p.counters.rejected.Add(1)
		return ErrPipelineClosed
	}
}

func (p *Pipeline) Receive(ctx context.Context) (event.SecurityEvent, error) {
	if err := ctx.Err(); err != nil {
		return event.SecurityEvent{}, fmt.Errorf("receive cancelled: %w", err)
	}

	select {
	case e, ok := <-p.events:
		if !ok {
			return event.SecurityEvent{}, ErrPipelineClosed
		}
		return e, nil
	case <-ctx.Done():
		return event.SecurityEvent{}, fmt.Errorf("receive cancelled: %w", ctx.Err())
	}
}

func (p *Pipeline) Close() {
	p.closeOnce.Do(func() {
		p.mu.Lock()

		p.closed = true
		close(p.shutdown)

		p.mu.Unlock()

		p.submissions.Wait()

		close(p.events)
	})
}
