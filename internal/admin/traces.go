package admin

import (
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/fluxaro/tachyon/internal/stream"
)

const (
	liveRingCapacity       = 500
	liveSubscriberChanSize = 64
)

// TraceEvent represents a single live request trace sent to /admin/api/live.
// It never includes API keys, prompts, or response bodies.
type TraceEvent struct {
	TS         time.Time `json:"ts"`
	RequestID  string    `json:"request_id"`
	Model      string    `json:"model"`
	Provider   string    `json:"provider"`
	Status     int       `json:"status"`
	Cache      string    `json:"cache"`
	Failovers  int       `json:"failovers"`
	TTFTMs     int       `json:"ttft_ms"`
	DurationMs int       `json:"duration_ms"`
	Tokens     int       `json:"tokens"`
	Kind       string    `json:"kind"`
}

// LiveHub maintains a 500-event ring buffer and fans out live TraceEvents to
// bounded per-subscriber channels, dropping slow subscribers cleanly.
type LiveHub struct {
	mu      sync.RWMutex
	ring    []TraceEvent
	head    int
	count   int
	subs    map[uint64]chan TraceEvent
	nextID  uint64
	closed  bool
	dropped int64
}

// NewLiveHub creates a LiveHub with a 500-event ring buffer.
func NewLiveHub() *LiveHub {
	return &LiveHub{
		ring: make([]TraceEvent, liveRingCapacity),
		subs: make(map[uint64]chan TraceEvent),
	}
}

// Publish records ev into the ring buffer and fans it out non-blockingly.
// Slow subscribers whose channel buffer is full are dropped and closed.
func (h *LiveHub) Publish(ev TraceEvent) {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}

	h.ring[h.head] = ev
	h.head = (h.head + 1) % liveRingCapacity
	if h.count < liveRingCapacity {
		h.count++
	}

	for id, ch := range h.subs {
		select {
		case ch <- ev:
		default:
			close(ch)
			delete(h.subs, id)
			h.dropped++
		}
	}
}

// DroppedSubscribers returns the number of slow subscribers dropped so far.
func (h *LiveHub) DroppedSubscribers() int64 {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.dropped
}

// Subscribe returns a snapshot of buffered recent events, a live channel, and
// an unsubscribe function.
func (h *LiveHub) Subscribe() (recent []TraceEvent, ch <-chan TraceEvent, unsubscribe func()) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.count > 0 {
		recent = make([]TraceEvent, 0, h.count)
		start := (h.head - h.count + liveRingCapacity) % liveRingCapacity
		for i := range h.count {
			recent = append(recent, h.ring[(start+i)%liveRingCapacity])
		}
	}

	if h.closed {
		closedCh := make(chan TraceEvent)
		close(closedCh)
		return recent, closedCh, func() {}
	}

	id := h.nextID
	h.nextID++
	subCh := make(chan TraceEvent, liveSubscriberChanSize)
	h.subs[id] = subCh

	return recent, subCh, func() {
		h.mu.Lock()
		if c, ok := h.subs[id]; ok {
			delete(h.subs, id)
			close(c)
		}
		h.mu.Unlock()
	}
}

// Close closes all active subscriber channels.
func (h *LiveHub) Close() {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}
	h.closed = true
	for id, ch := range h.subs {
		close(ch)
		delete(h.subs, id)
	}
}

func (h *Handler) handleLive(w http.ResponseWriter, r *http.Request) {
	if h.deps.Live == nil {
		writeError(w, http.StatusServiceUnavailable, "server_error", "live_unavailable", "live trace hub not configured")
		return
	}

	recent, ch, unsub := h.deps.Live.Subscribe()
	defer unsub()

	sw := stream.NewWriter(w)
	for _, ev := range recent {
		data, err := json.Marshal(ev)
		if err != nil {
			continue
		}
		if err := sw.WriteData(data); err != nil {
			return
		}
	}

	for {
		select {
		case <-r.Context().Done():
			return
		case ev, ok := <-ch:
			if !ok {
				return
			}
			data, err := json.Marshal(ev)
			if err != nil {
				continue
			}
			if err := sw.WriteData(data); err != nil {
				return
			}
		}
	}
}
