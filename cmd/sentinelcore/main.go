/*
package main

import "fmt"

	func main() {
		fmt.Println("SentinalCore - Security Intelligence Platform")
		fmt.Println("Initialising system...")
	}
*/
package main

import (
	"context"
	"fmt"
	"sync"

	"github.com/harryt05/SentinelCore/internal/event"
	"github.com/harryt05/SentinelCore/internal/ingestion"
	"github.com/harryt05/SentinelCore/internal/simulation"
)

func main() {
	fmt.Println("SentinelCore - Security Intelligence Platform")

	ctx := context.Background()

	pipeline := ingestion.NewPipeline(10)

	handler := func(
		ctx context.Context,
		e event.SecurityEvent,
	) error {
		fmt.Printf(
			"[%s] %s | %s\n",
			e.Source,
			e.Type,
			e.Message,
		)

		return nil
	}

	workers := pipeline.StartWorkers(ctx, 4, handler)

	producers := []simulation.Producer{
		{
			Source:    event.Honeypot,
			EventType: event.AuthenticationFailure,
			Hostname:  "honeypot-01",
			Count:     5,
		},
		{
			Source:    event.Network,
			EventType: event.NetworkConnection,
			Hostname:  "network-01",
			Count:     5,
		},
		{
			Source:    event.Endpoint,
			EventType: event.ProcessCreation,
			Hostname:  "endpoint-01",
			Count:     5,
		},
	}

	var producerWG sync.WaitGroup

	for _, producer := range producers {
		producerWG.Add(1)

		go func(p simulation.Producer) {
			defer producerWG.Done()

			if err := p.Run(ctx, pipeline); err != nil {
				fmt.Println(err)
			}
		}(producer)
	}

	producerWG.Wait()

	fmt.Println("All producers finished")
	fmt.Println("Closing pipeline...")

	pipeline.Close()

	workers.Wait()

	stats := pipeline.Stats()

	fmt.Println("\n--- Pipeline Statistics ---")
	fmt.Printf("Submitted:      %d\n", stats.Submitted)
	fmt.Printf("Rejected:       %d\n", stats.Rejected)
	fmt.Printf("Cancelled:      %d\n", stats.Cancelled)
	fmt.Printf("Processed:      %d\n", stats.Processed)
	fmt.Printf("Failed:         %d\n", stats.Failed)
	fmt.Printf("Queue size:     %d\n", stats.QueueSize)
	fmt.Printf("Queue capacity: %d\n", stats.QueueCapacity)
	fmt.Println("---------------------------")

	fmt.Println("All workers finished")
	fmt.Println("SentinelCore shut down successfully")
}
