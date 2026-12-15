package telemetry

import "sync/atomic"

// Stats reports point-in-time counters for the telemetry pipeline.
type Stats struct {
	Emitted  int64
	Written  int64
	Dropped  int64
	Spilled  int64
	QueueLen int64
}

// Metrics exposes drop count and queue depth atomics for Prometheus/admin hooks.
type Metrics interface {
	Stats() Stats
}

type pipelineCounters struct {
	emitted atomic.Int64
	written atomic.Int64
	dropped atomic.Int64
	spilled atomic.Int64
}
