package simulation

import (
	"context"
	"fmt"

	"github.com/harryt05/SentinelCore/internal/event"
	"github.com/harryt05/SentinelCore/internal/ingestion"
)

type Producer struct {
	Source    event.EventSource
	EventType event.EventType
	Hostname  string
	Count     int
}

func (p Producer) Run(ctx context.Context, pipeline *ingestion.Pipeline) error {
	for i := 0; i < p.Count; i++ {
		e := event.NewSecurityEvent(
			p.EventType,
			p.Source,
			p.Hostname,
			fmt.Sprintf("Simulated event %d", i+1),
		)

		if err := pipeline.Submit(ctx, e); err != nil {
			return fmt.Errorf(
				"producer %s failed: %w",
				p.Source,
				err,
			)
		}
	}

	return nil
}
