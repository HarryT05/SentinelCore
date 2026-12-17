package ingestion

import "sync/atomic"

type pipelineCounters struct {
	submitted atomic.Uint64
	rejected  atomic.Uint64
	cancelled atomic.Uint64
	processed atomic.Uint64
	failed    atomic.Uint64
}

type PipelineStats struct {
	Submitted     uint64 `json:"submitted"`
	Rejected      uint64 `json:"rejected"`
	Cancelled     uint64 `json:"cancelled"`
	Processed     uint64 `json:"processed"`
	Failed        uint64 `json:"failed"`
	QueueSize     int    `json:"queue_size"`
	QueueCapacity int    `json:"queue_capacity"`
}

func (p *Pipeline) Stats() PipelineStats {
	return PipelineStats{
		Submitted:     p.counters.submitted.Load(),
		Rejected:      p.counters.rejected.Load(),
		Cancelled:     p.counters.cancelled.Load(),
		Processed:     p.counters.processed.Load(),
		Failed:        p.counters.failed.Load(),
		QueueSize:     len(p.events),
		QueueCapacity: cap(p.events),
	}
}
