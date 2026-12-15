package privacy

import (
	"github.com/fluxaro/tachyon/internal/provider"
)

type toolRehydratorKey struct {
	choiceIdx int
	toolIdx   int
}

// WrapStream wraps st to rehydrate redacted placeholders in streamed content
// and tool-call argument deltas. When m is nil or empty, st is returned
// directly with zero overhead.
func WrapStream(st provider.Stream, m *Mapping) provider.Stream {
	if m == nil || m.Len() == 0 {
		return st
	}
	return &rehydratingStream{
		inner:   st,
		mapping: m,
		content: make(map[int]*Rehydrator),
		args:    make(map[toolRehydratorKey]*Rehydrator),
	}
}

type rehydratingStream struct {
	inner   provider.Stream
	mapping *Mapping
	content map[int]*Rehydrator
	args    map[toolRehydratorKey]*Rehydrator
	pending *provider.Chunk
}

func (s *rehydratingStream) contentRehydrator(choiceIdx int) *Rehydrator {
	rh, ok := s.content[choiceIdx]
	if !ok {
		rh = NewRehydrator(s.mapping)
		s.content[choiceIdx] = rh
	}
	return rh
}

func (s *rehydratingStream) argRehydrator(choiceIdx, toolIdx int) *Rehydrator {
	k := toolRehydratorKey{choiceIdx: choiceIdx, toolIdx: toolIdx}
	rh, ok := s.args[k]
	if !ok {
		rh = NewRehydrator(s.mapping)
		s.args[k] = rh
	}
	return rh
}

func (s *rehydratingStream) Recv() (*provider.Chunk, error) {
	if s.pending != nil {
		ch := s.pending
		s.pending = nil
		return ch, nil
	}

	ch, err := s.inner.Recv()
	if err != nil {
		return nil, err
	}

	var flushChoices []provider.ChunkChoice
	for i := range ch.Choices {
		c := &ch.Choices[i]
		if c.Delta.Content != "" {
			c.Delta.Content = s.contentRehydrator(c.Index).Push(c.Delta.Content)
		}
		for j := range c.Delta.ToolCalls {
			tc := &c.Delta.ToolCalls[j]
			if tc.Function.Arguments != "" {
				tIdx := 0
				if tc.Index != nil {
					tIdx = *tc.Index
				}
				tc.Function.Arguments = s.argRehydrator(c.Index, tIdx).Push(tc.Function.Arguments)
			}
		}

		if c.FinishReason != nil {
			var fc provider.ChunkChoice
			fc.Index = c.Index
			hasFlush := false
			if rem := s.contentRehydrator(c.Index).Flush(); rem != "" {
				fc.Delta.Content = rem
				hasFlush = true
			}
			for k, rh := range s.args {
				if k.choiceIdx != c.Index {
					continue
				}
				if rem := rh.Flush(); rem != "" {
					idx := k.toolIdx
					fc.Delta.ToolCalls = append(fc.Delta.ToolCalls, provider.ToolCall{
						Index:    &idx,
						Function: provider.FunctionCall{Arguments: rem},
					})
					hasFlush = true
				}
			}
			if hasFlush {
				flushChoices = append(flushChoices, fc)
			}
		}
	}

	if len(flushChoices) > 0 {
		s.pending = ch
		return &provider.Chunk{
			ID:      ch.ID,
			Object:  ch.Object,
			Created: ch.Created,
			Model:   ch.Model,
			Choices: flushChoices,
		}, nil
	}
	return ch, nil
}

func (s *rehydratingStream) Usage() *provider.Usage {
	return s.inner.Usage()
}

func (s *rehydratingStream) Close() error {
	return s.inner.Close()
}

// RehydrateResponse rehydrates placeholders in a non-streaming ChatResponse.
// When m is nil or empty, resp is returned unchanged.
func RehydrateResponse(resp *provider.ChatResponse, m *Mapping) *provider.ChatResponse {
	if resp == nil || m == nil || m.Len() == 0 {
		return resp
	}
	for i := range resp.Choices {
		msg := &resp.Choices[i].Message
		if txt := msg.Content.Text(); txt != "" {
			msg.Content = provider.NewTextContent(RehydrateText(txt, m))
		}
		for j := range msg.ToolCalls {
			tc := &msg.ToolCalls[j]
			if tc.Function.Arguments != "" {
				tc.Function.Arguments = RehydrateText(tc.Function.Arguments, m)
			}
		}
	}
	return resp
}
