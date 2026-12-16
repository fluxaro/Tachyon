package cache

import (
	"context"
	"io"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/fluxaro/tachyon/internal/provider"
)

// ReplayResponse reconstructs a non-streaming ChatResponse from a cached Entry,
// rewriting the model field to publicModel.
func ReplayResponse(e *Entry, publicModel string) *provider.ChatResponse {
	if e == nil {
		return nil
	}
	model := publicModel
	if model == "" {
		model = e.Model
	}
	var id string
	created := e.Created

	type choiceAcc struct {
		index        int
		role         string
		content      strings.Builder
		toolCalls    map[int]*toolCallAcc
		finishReason *string
	}
	byIdx := make(map[int]*choiceAcc)

	for i := range e.Chunks {
		ch := &e.Chunks[i]
		if id == "" && ch.ID != "" {
			id = ch.ID
		}
		if created == 0 && ch.Created != 0 {
			created = ch.Created
		}
		for j := range ch.Choices {
			cc := &ch.Choices[j]
			acc, ok := byIdx[cc.Index]
			if !ok {
				acc = &choiceAcc{
					index:     cc.Index,
					toolCalls: make(map[int]*toolCallAcc),
				}
				byIdx[cc.Index] = acc
			}
			if cc.Delta.Role != "" && acc.role == "" {
				acc.role = cc.Delta.Role
			}
			if cc.Delta.Content != "" {
				acc.content.WriteString(cc.Delta.Content)
			}
			for k := range cc.Delta.ToolCalls {
				tc := &cc.Delta.ToolCalls[k]
				tcIdx := k
				if tc.Index != nil {
					tcIdx = *tc.Index
				}
				tca, exists := acc.toolCalls[tcIdx]
				if !exists {
					tca = &toolCallAcc{index: tcIdx}
					acc.toolCalls[tcIdx] = tca
				}
				if tc.ID != "" {
					tca.id = tc.ID
				}
				if tc.Type != "" {
					tca.typ = tc.Type
				}
				if tc.Function.Name != "" {
					tca.name += tc.Function.Name
				}
				if tc.Function.Arguments != "" {
					tca.args.WriteString(tc.Function.Arguments)
				}
			}
			if cc.FinishReason != nil {
				fr := *cc.FinishReason
				acc.finishReason = &fr
			}
		}
	}

	indices := make([]int, 0, len(byIdx))
	for idx := range byIdx {
		indices = append(indices, idx)
	}
	sort.Ints(indices)

	choices := make([]provider.Choice, 0, len(indices))
	for _, idx := range indices {
		acc := byIdx[idx]
		role := acc.role
		if role == "" {
			role = "assistant"
		}
		var tcs []provider.ToolCall
		if len(acc.toolCalls) > 0 {
			tcIndices := make([]int, 0, len(acc.toolCalls))
			for ti := range acc.toolCalls {
				tcIndices = append(tcIndices, ti)
			}
			sort.Ints(tcIndices)
			tcs = make([]provider.ToolCall, 0, len(tcIndices))
			for _, ti := range tcIndices {
				tca := acc.toolCalls[ti]
				tcs = append(tcs, provider.ToolCall{
					ID:   tca.id,
					Type: tca.typ,
					Function: provider.FunctionCall{
						Name:      tca.name,
						Arguments: tca.args.String(),
					},
				})
			}
		}
		choices = append(choices, provider.Choice{
			Index: acc.index,
			Message: provider.Message{
				Role:      role,
				Content:   provider.NewTextContent(acc.content.String()),
				ToolCalls: tcs,
			},
			FinishReason: acc.finishReason,
		})
	}

	var usageCopy *provider.Usage
	if e.Usage != nil {
		u := *e.Usage
		usageCopy = &u
	}

	return &provider.ChatResponse{
		ID:      id,
		Object:  "chat.completion",
		Created: created,
		Model:   model,
		Choices: choices,
		Usage:   usageCopy,
	}
}

type toolCallAcc struct {
	index int
	id    string
	typ   string
	name  string
	args  strings.Builder
}

type replayStream struct {
	ctx         context.Context
	entry       *Entry
	publicModel string
	delay       time.Duration

	mu     sync.Mutex
	pos    int
	eof    bool
	closed bool
}

// ReplayStream returns a pull-based provider.Stream that replays the chunks
// stored in entry, rewriting each chunk's model field to publicModel and
// optionally sleeping delay between chunks.
func ReplayStream(ctx context.Context, e *Entry, publicModel string, delay time.Duration) provider.Stream {
	return &replayStream{
		ctx:         ctx,
		entry:       e,
		publicModel: publicModel,
		delay:       delay,
	}
}

// Recv returns the next cached chunk or io.EOF when all chunks have been emitted.
func (r *replayStream) Recv() (*provider.Chunk, error) {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil, io.EOF
	}
	if r.entry == nil || r.pos >= len(r.entry.Chunks) {
		r.eof = true
		r.mu.Unlock()
		return nil, io.EOF
	}
	idx := r.pos
	r.pos++
	delay := r.delay
	r.mu.Unlock()

	if r.ctx != nil {
		if err := r.ctx.Err(); err != nil {
			return nil, err
		}
	}
	if idx > 0 && delay > 0 {
		timer := time.NewTimer(delay)
		var done <-chan struct{}
		if r.ctx != nil {
			done = r.ctx.Done()
		}
		select {
		case <-timer.C:
		case <-done:
			timer.Stop()
			return nil, r.ctx.Err()
		}
	}

	ch := cloneChunk(&r.entry.Chunks[idx])
	if r.publicModel != "" {
		ch.Model = r.publicModel
	}
	return &ch, nil
}

// Usage returns the cached usage summary after io.EOF has been reached.
func (r *replayStream) Usage() *provider.Usage {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.eof || r.entry == nil || r.entry.Usage == nil {
		return nil
	}
	u := *r.entry.Usage
	return &u
}

// Close marks the replay stream closed.
func (r *replayStream) Close() error {
	r.mu.Lock()
	r.closed = true
	r.mu.Unlock()
	return nil
}
