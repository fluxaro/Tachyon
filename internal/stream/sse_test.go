package stream

import (
	"bytes"
	"errors"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

type chunkedReader struct {
	data []byte
	pos  int
	next func(rem int) int
}

func (c *chunkedReader) Read(p []byte) (int, error) {
	if c.pos >= len(c.data) {
		return 0, io.EOF
	}
	n := c.next(len(c.data) - c.pos)
	if n > len(p) {
		n = len(p)
	}
	if n < 1 {
		n = 1
	}
	copy(p, c.data[c.pos:c.pos+n])
	c.pos += n
	return n, nil
}

func readAllEvents(t *testing.T, r io.Reader, opts ReaderOptions) ([]Event, error) {
	t.Helper()
	sr := NewReader(r, opts)
	defer func() { _ = sr.Close() }()

	var out []Event
	for {
		ev, err := sr.Next()
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return out, err
		}
		out = append(out, ev.Clone())
	}
}

func TestReaderCases(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		input   string
		opts    ReaderOptions
		want    []Event
		wantErr error
	}{
		{
			name:  "basic data and done",
			input: "data: {\"a\":1}\n\ndata: [DONE]\n\n",
			want: []Event{
				{Data: []byte(`{"a":1}`)},
				{Data: []byte(`[DONE]`)},
			},
		},
		{
			name:  "multiline data joined with newline",
			input: "data: line1\ndata: line2\ndata: line3\n\n",
			want: []Event{
				{Data: []byte("line1\nline2\nline3")},
			},
		},
		{
			name:  "comments ignored",
			input: ": keepalive\n\n: another comment\ndata: hello\n: mid-event comment\ndata: world\n\n",
			want: []Event{
				{Data: []byte("hello\nworld")},
			},
		},
		{
			name:  "crlf line endings",
			input: "event: ping\r\nid: 42\r\nretry: 1500\r\ndata: ok\r\n\r\n",
			want: []Event{
				{Name: "ping", ID: "42", Retry: 1500, Data: []byte("ok")},
			},
		},
		{
			name:  "cr only line endings",
			input: "data: first\r\rdata: second\r\r",
			want: []Event{
				{Data: []byte("first")},
				{Data: []byte("second")},
			},
		},
		{
			name:  "missing trailing blank line at EOF",
			input: "data: one\n\ndata: two",
			want: []Event{
				{Data: []byte("one")},
				{Data: []byte("two")},
			},
		},
		{
			name:  "optional space after colon",
			input: "data:no-space\n\ndata:  two-spaces\n\n",
			want: []Event{
				{Data: []byte("no-space")},
				{Data: []byte(" two-spaces")},
			},
		},
		{
			name:    "event too large",
			input:   "data: " + strings.Repeat("x", 100) + "\n\n",
			opts:    ReaderOptions{MaxEventSize: 64},
			wantErr: ErrEventTooLarge,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := readAllEvents(t, strings.NewReader(tc.input), tc.opts)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("err = %v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}

	// Verify IsDone helper.
	ev := Event{Data: []byte("[DONE]")}
	if !ev.IsDone() {
		t.Fatalf("expected IsDone() = true")
	}
}

func TestReaderArbitrarySplitBoundaries(t *testing.T) {
	t.Parallel()

	raw := []byte(
		": comment\r\n" +
			"event: delta\r\n" +
			"id: 1\r\n" +
			"data: {\"text\":\"a\"}\r\n\r\n" +
			"data: line1\ndata: line2\n\n" +
			"data: cr-only\r\r" +
			"data: [DONE]\r\n\r\n",
	)

	baseline, err := readAllEvents(t, bytes.NewReader(raw), ReaderOptions{})
	if err != nil {
		t.Fatalf("baseline error: %v", err)
	}

	oneByte, err := readAllEvents(t, &chunkedReader{
		data: raw,
		next: func(int) int { return 1 },
	}, ReaderOptions{})
	if err != nil {
		t.Fatalf("oneByte error: %v", err)
	}
	if !reflect.DeepEqual(oneByte, baseline) {
		t.Fatalf("oneByte mismatch:\ngot:  %+v\nwant: %+v", oneByte, baseline)
	}

	rng := rand.New(rand.NewSource(42)) //nolint:gosec // deterministic test PRNG
	randChunks, err := readAllEvents(t, &chunkedReader{
		data: raw,
		next: func(int) int { return rng.Intn(7) + 1 },
	}, ReaderOptions{})
	if err != nil {
		t.Fatalf("randChunks error: %v", err)
	}
	if !reflect.DeepEqual(randChunks, baseline) {
		t.Fatalf("randChunks mismatch:\ngot:  %+v\nwant: %+v", randChunks, baseline)
	}
}

type failingWriter struct {
	http.ResponseWriter
	failAfter int
	writes    int
}

func (f *failingWriter) Write(p []byte) (int, error) {
	f.writes++
	if f.writes > f.failAfter {
		return 0, errors.New("client disconnected")
	}
	return f.ResponseWriter.Write(p)
}

func TestWriterHeadersAndFlush(t *testing.T) {
	t.Parallel()

	rec := httptest.NewRecorder()
	w := NewWriter(rec)

	if got := rec.Header().Get("Content-Type"); got != "" {
		t.Fatalf("headers set before first write: %q", got)
	}

	if err := w.WriteComment("keepalive"); err != nil {
		t.Fatalf("WriteComment: %v", err)
	}
	if !rec.Flushed {
		t.Fatalf("expected Flush after WriteComment")
	}
	if got := rec.Header().Get("Content-Type"); got != "text/event-stream" {
		t.Fatalf("Content-Type = %q, want text/event-stream", got)
	}
	if got := rec.Header().Get("Cache-Control"); got != "no-cache" {
		t.Fatalf("Cache-Control = %q, want no-cache", got)
	}
	if got := rec.Header().Get("Connection"); got != "keep-alive" {
		t.Fatalf("Connection = %q, want keep-alive", got)
	}
	if got := rec.Header().Get("X-Accel-Buffering"); got != "no" {
		t.Fatalf("X-Accel-Buffering = %q, want no", got)
	}

	rec.Flushed = false
	if err := w.WriteData([]byte(`{"id":1}`)); err != nil {
		t.Fatalf("WriteData: %v", err)
	}
	if !rec.Flushed {
		t.Fatalf("expected Flush after WriteData")
	}

	rec.Flushed = false
	if err := w.WriteDone(); err != nil {
		t.Fatalf("WriteDone: %v", err)
	}
	if !rec.Flushed {
		t.Fatalf("expected Flush after WriteDone")
	}

	wantBody := ": keepalive\n\ndata: {\"id\":1}\n\ndata: [DONE]\n\n"
	if rec.Body.String() != wantBody {
		t.Fatalf("body = %q, want %q", rec.Body.String(), wantBody)
	}

	// Client disconnect returns error.
	fw := &failingWriter{ResponseWriter: httptest.NewRecorder(), failAfter: 0}
	w2 := NewWriter(fw)
	if err := w2.WriteData([]byte("hi")); err == nil {
		t.Fatalf("expected error on disconnected client")
	}
}

func TestMeter(t *testing.T) {
	t.Parallel()

	now := time.Unix(1000, 0)
	clock := func() time.Time { return now }

	m := NewMeter(clock)
	if m.TTFT() != 0 || m.FirstByteDuration() != 0 {
		t.Fatalf("expected zero TTFT/FirstByte initially")
	}

	now = now.Add(50 * time.Millisecond)
	m.RecordChunk(128) // role-only chunk
	now = now.Add(100 * time.Millisecond)
	m.RecordChunk(256)
	m.MarkFirstContent()
	now = now.Add(200 * time.Millisecond)
	m.MarkFirstContent() // second call must be a no-op

	if got := m.FirstByteDuration(); got != 50*time.Millisecond {
		t.Fatalf("FirstByteDuration = %v, want 50ms", got)
	}
	if got := m.TTFT(); got != 150*time.Millisecond {
		t.Fatalf("TTFT = %v, want 150ms", got)
	}
	if got := m.Duration(); got != 350*time.Millisecond {
		t.Fatalf("Duration = %v, want 350ms", got)
	}
	if m.Chunks() != 2 || m.Bytes() != 384 {
		t.Fatalf("Chunks=%d Bytes=%d, want 2/384", m.Chunks(), m.Bytes())
	}
}

func FuzzReader(f *testing.F) {
	f.Add([]byte("data: hello\n\ndata: [DONE]\n\n"))
	f.Add([]byte(": comment\r\nevent: msg\r\ndata: a\r\ndata: b\r\n\r\n"))
	f.Add([]byte("data: cr\r\r"))

	f.Fuzz(func(_ *testing.T, data []byte) {
		r := NewReader(bytes.NewReader(data), ReaderOptions{MaxEventSize: 4096})
		defer func() { _ = r.Close() }()
		for {
			_, err := r.Next()
			if err != nil {
				return
			}
		}
	})
}

// Target: < 2 allocs per event in steady state.
func BenchmarkReaderNext(b *testing.B) {
	payload := bytes.Repeat([]byte("data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n"), 100)
	var br bytes.Reader
	b.ReportAllocs()
	for b.Loop() {
		br.Reset(payload)
		r := NewReader(&br, ReaderOptions{})
		for {
			_, err := r.Next()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				b.Fatal(err)
			}
		}
		_ = r.Close()
	}
}

type discardResponseWriter struct {
	hdr http.Header
}

func (d *discardResponseWriter) Header() http.Header         { return d.hdr }
func (d *discardResponseWriter) Write(p []byte) (int, error) { return len(p), nil }
func (d *discardResponseWriter) WriteHeader(int)             {}
func (d *discardResponseWriter) Flush()                      {}

// Target: < 2 allocs per event in steady state.
func BenchmarkWriterWriteData(b *testing.B) {
	dw := &discardResponseWriter{hdr: make(http.Header)}
	w := NewWriter(dw)
	data := []byte(`{"id":"chatcmpl-1","choices":[{"delta":{"content":"hello"}}]}`)
	b.ReportAllocs()
	for b.Loop() {
		if err := w.WriteData(data); err != nil {
			b.Fatal(err)
		}
	}
}
