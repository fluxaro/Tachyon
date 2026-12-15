package privacy

import (
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/fluxaro/tachyon/internal/provider"
)

func TestRehydratorAllSplitOffsets(t *testing.T) {
	t.Parallel()

	r := NewRedactor(nil)
	orig := "Hello alice@example.com, your key is sk-proj-abcdefghijklmnopqrstuvwxyz1234!"
	redacted, m := r.Redact(orig)
	defer m.Release()

	// Split at every single byte offset.
	for split := 0; split <= len(redacted); split++ {
		rh := NewRehydrator(m)
		var out strings.Builder
		out.WriteString(rh.Push(redacted[:split]))
		out.WriteString(rh.Push(redacted[split:]))
		out.WriteString(rh.Flush())
		if out.String() != orig {
			t.Fatalf("split=%d mismatch: got %q, want %q", split, out.String(), orig)
		}
	}
}

func TestRehydratorEdgeCases(t *testing.T) {
	t.Parallel()

	r := NewRedactor(nil)
	_, m := r.Redact("alice@example.com and bob@example.com")
	defer m.Release()

	// Adjacent placeholders.
	rh := NewRehydrator(m)
	got := rh.Push("[REDACTED_EMAIL_1][REDACTED_EMAIL_2]") + rh.Flush()
	if got != "alice@example.com"+"bob@example.com" {
		t.Fatalf("adjacent = %q", got)
	}

	// Partial '[' followed by non-placeholder text.
	rh2 := NewRehydrator(m)
	p1 := rh2.Push("arr[0] and [REDAC")
	p2 := rh2.Push("TED_OTHER] [REDACTED_X_9]")
	p3 := rh2.Flush()
	if p1+p2+p3 != "arr[0] and [REDACTED_OTHER] [REDACTED_X_9]" {
		t.Fatalf("non-placeholder = %q", p1+p2+p3)
	}

	// Unterminated '[' at EOF emitted verbatim on Flush.
	rh3 := NewRehydrator(m)
	if s := rh3.Push("tail [RED"); s != "tail " {
		t.Fatalf("expected holdback, got %q", s)
	}
	if f := rh3.Flush(); f != "[RED" {
		t.Fatalf("Flush = %q, want [RED", f)
	}

	// UTF-8 multi-byte rune split across Push calls must not split rune.
	emoji := "🚀" // 4 bytes
	rh4 := NewRehydrator(m)
	part1 := rh4.Push("hi " + emoji[:2])
	if part1 != "hi " {
		t.Fatalf("split rune leaked partial bytes: %q", part1)
	}
	part2 := rh4.Push(emoji[2:] + "!")
	if part1+part2+rh4.Flush() != "hi 🚀!" {
		t.Fatalf("utf8 round-trip failed")
	}
}

type sliceStream struct {
	chunks []*provider.Chunk
	idx    int
	usage  *provider.Usage
}

func (s *sliceStream) Recv() (*provider.Chunk, error) {
	if s.idx >= len(s.chunks) {
		return nil, io.EOF
	}
	ch := s.chunks[s.idx]
	s.idx++
	return ch, nil
}
func (s *sliceStream) Usage() *provider.Usage { return s.usage }
func (s *sliceStream) Close() error           { return nil }

func TestWrapStreamEmptyMappingZeroCostAndFinishReasonOrder(t *testing.T) {
	t.Parallel()

	inner := &sliceStream{}
	if got := WrapStream(inner, NewMapping()); got != inner {
		t.Fatalf("expected WrapStream with empty Mapping to return inner stream unwrapped")
	}

	r := NewRedactor(nil)
	_, m := r.Redact("alice@example.com")
	defer m.Release()

	stop := "stop"
	idx0 := 0
	st := WrapStream(&sliceStream{
		chunks: []*provider.Chunk{
			{ID: "c1", Choices: []provider.ChunkChoice{{Index: 0, Delta: provider.Delta{Content: "hi [RED"}}}},
			{ID: "c2", Choices: []provider.ChunkChoice{{Index: 0, Delta: provider.Delta{
				ToolCalls: []provider.ToolCall{{Index: &idx0, Function: provider.FunctionCall{Arguments: `{"e":"[REDAC`}}},
			}}}},
			{ID: "c3", Choices: []provider.ChunkChoice{{Index: 0, FinishReason: &stop}}},
		},
	}, m)

	var got []*provider.Chunk
	for {
		ch, err := st.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, ch)
	}

	// Held "[RED" and `{"e":"[REDAC` must be flushed BEFORE the finish_reason chunk!
	if len(got) != 4 {
		t.Fatalf("len(chunks) = %d, want 4", len(got))
	}
	if got[2].Choices[0].FinishReason != nil || got[2].Choices[0].Delta.Content != "[RED" {
		t.Fatalf("expected flush chunk before finish_reason, got %+v", got[2])
	}
	if got[3].Choices[0].FinishReason == nil || *got[3].Choices[0].FinishReason != "stop" {
		t.Fatalf("expected finish_reason chunk last, got %+v", got[3])
	}
}

func FuzzRehydrate(f *testing.F) {
	f.Add("contact alice@example.com and key sk-proj-abcdefghijklmnopqrstuvwxyz1234", uint8(3))
	f.Add("hello world 🚀!", uint8(1))

	r := NewRedactor(nil)
	f.Fuzz(func(t *testing.T, text string, chunkSize uint8) {
		redacted, m := r.Redact(text)
		defer m.Release()

		step := int(chunkSize%16) + 1
		rh := NewRehydrator(m)
		var out strings.Builder
		for i := 0; i < len(redacted); i += step {
			end := min(i+step, len(redacted))
			out.WriteString(rh.Push(redacted[i:end]))
		}
		out.WriteString(rh.Flush())
		if out.String() != text {
			t.Fatalf("round-trip mismatch:\norig: %q\ngot:  %q", text, out.String())
		}
	})
}

func BenchmarkPush(b *testing.B) {
	r := NewRedactor(nil)
	redacted, m := r.Redact("hello alice@example.com world")
	defer m.Release()

	rh := NewRehydrator(m)
	b.ReportAllocs()
	for b.Loop() {
		_ = rh.Push(redacted)
		_ = rh.Flush()
	}
}
