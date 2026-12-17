package ingestion

import (
	"context"
	"fmt"
	"sync"

	"github.com/harryt05/SentinelCore/internal/event"
)

type EventHandler func(ctx context.Context, e event.SecurityEvent) error

func (p *Pipeline) runWorker(ctx context.Context, workerID int, handler EventHandler) {
	for {
		e, err := p.Receive(ctx)

		if err != nil {
			return
		}

		if err := handler(ctx, e); err != nil {
			p.counters.failed.Add(1)

			fmt.Printf(
				"Worker %d failed to process event %s: %v\n",
				workerID,
				e.ID,
				err,
			)
		} else {
			p.counters.processed.Add(1)
		}
	}
}

func (p *Pipeline) StartWorkers(ctx context.Context, workerCount int, handler EventHandler) *sync.WaitGroup {
	var wg sync.WaitGroup

	for i := 0; i < workerCount; i++ {
		wg.Add(1)

		go func(workerID int) {
			defer wg.Done()

			p.runWorker(ctx, workerID, handler)
		}(i + 1)
	}

	return &wg
}
