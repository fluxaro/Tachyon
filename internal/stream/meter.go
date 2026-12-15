package stream

import "time"

// Meter tracks timing and volume metrics for a single streamed response.
type Meter struct {
	clock        func() time.Time
	start        time.Time
	firstByte    time.Time
	firstContent time.Time
	chunks       int64
	bytes        int64
}

// NewMeter creates a Meter using the provided clock (or time.Now if nil).
func NewMeter(clock func() time.Time) *Meter {
	if clock == nil {
		clock = time.Now
	}
	return &Meter{
		clock: clock,
		start: clock(),
	}
}

// RecordChunk records receipt of a chunk of nBytes. The first call sets the
// first-byte timestamp.
func (m *Meter) RecordChunk(nBytes int) {
	if m.firstByte.IsZero() {
		m.firstByte = m.clock()
	}
	m.chunks++
	m.bytes += int64(nBytes)
}

// MarkFirstContent records the timestamp of the first non-empty content chunk.
// Subsequent calls are no-ops.
func (m *Meter) MarkFirstContent() {
	if m.firstContent.IsZero() {
		m.firstContent = m.clock()
	}
}

// TTFT returns the time to first non-empty content, or 0 if MarkFirstContent
// has not been called.
func (m *Meter) TTFT() time.Duration {
	if m.firstContent.IsZero() {
		return 0
	}
	return m.firstContent.Sub(m.start)
}

// FirstByteDuration returns the time to first byte, or 0 if no chunk has been
// recorded.
func (m *Meter) FirstByteDuration() time.Duration {
	if m.firstByte.IsZero() {
		return 0
	}
	return m.firstByte.Sub(m.start)
}

// Duration returns the elapsed time since the Meter was created.
func (m *Meter) Duration() time.Duration {
	return m.clock().Sub(m.start)
}

// Chunks returns the number of recorded chunks.
func (m *Meter) Chunks() int64 {
	return m.chunks
}

// Bytes returns the total number of recorded bytes.
func (m *Meter) Bytes() int64 {
	return m.bytes
}
