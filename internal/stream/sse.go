package stream

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net/http"
	"strconv"
)

// DefaultMaxEventSize is the default maximum size of a single SSE event (1 MiB).
const DefaultMaxEventSize = 1 << 20

// ErrEventTooLarge is returned when an SSE event exceeds MaxEventSize.
var ErrEventTooLarge = errors.New("stream: sse event exceeds max size")

var donePayload = []byte("[DONE]")

// Event represents a single parsed Server-Sent Event.
// Data aliases an internal reader buffer and is valid only until the next call
// to Reader.Next or Reader.Close. Call Clone to retain it across calls.
type Event struct {
	Name  string
	Data  []byte
	ID    string
	Retry int
}

// IsDone reports whether the event data is the OpenAI "[DONE]" sentinel.
func (e Event) IsDone() bool {
	return bytes.Equal(e.Data, donePayload)
}

// Clone returns a copy of Event with an independent Data slice.
func (e Event) Clone() Event {
	if e.Data == nil {
		return e
	}
	cp := make([]byte, len(e.Data))
	copy(cp, e.Data)
	e.Data = cp
	return e
}

// ReaderOptions configures an SSE Reader.
type ReaderOptions struct {
	MaxEventSize int
}

// Reader parses Server-Sent Events from an io.Reader.
type Reader struct {
	br           *bufio.Reader
	maxEventSize int
	lineBuf      *[]byte
	dataBuf      *[]byte
	lastWasCR    bool
	closed       bool
}

// NewReader creates a new SSE Reader with the given options.
func NewReader(r io.Reader, opts ReaderOptions) *Reader {
	maxSize := opts.MaxEventSize
	if maxSize <= 0 {
		maxSize = DefaultMaxEventSize
	}
	return &Reader{
		br:           getBufioReader(r),
		maxEventSize: maxSize,
		lineBuf:      getByteSlice(),
		dataBuf:      getByteSlice(),
	}
}

// Close releases pooled buffers held by the Reader.
func (r *Reader) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	putBufioReader(r.br)
	r.br = nil
	putByteSlice(r.lineBuf)
	r.lineBuf = nil
	putByteSlice(r.dataBuf)
	r.dataBuf = nil
	return nil
}

// Next reads and returns the next SSE Event. At the end of the stream it
// returns io.EOF. The returned Event.Data is valid only until the next Next
// or Close call; call Event.Clone() to keep a copy.
func (r *Reader) Next() (Event, error) {
	if r.closed {
		return Event{}, io.EOF
	}

	*r.dataBuf = (*r.dataBuf)[:0]
	var ev Event
	hasField := false
	hasData := false

	for {
		line, err := r.readLine()
		if err != nil {
			if errors.Is(err, io.EOF) && hasField {
				if hasData {
					ev.Data = *r.dataBuf
				}
				return ev, nil
			}
			return Event{}, err
		}

		if len(line) == 0 {
			if hasField {
				if hasData {
					ev.Data = *r.dataBuf
				}
				return ev, nil
			}
			continue
		}

		if line[0] == ':' {
			continue
		}

		field, value := splitField(line)
		switch string(field) {
		case "data":
			if hasData {
				if len(*r.dataBuf)+1 > r.maxEventSize {
					return Event{}, ErrEventTooLarge
				}
				*r.dataBuf = append(*r.dataBuf, '\n')
			}
			if len(*r.dataBuf)+len(value) > r.maxEventSize {
				return Event{}, ErrEventTooLarge
			}
			*r.dataBuf = append(*r.dataBuf, value...)
			hasData = true
			hasField = true
		case "event":
			ev.Name = string(value)
			hasField = true
		case "id":
			if bytes.IndexByte(value, 0) < 0 {
				ev.ID = string(value)
				hasField = true
			}
		case "retry":
			if n, convErr := strconv.Atoi(string(value)); convErr == nil && n >= 0 {
				ev.Retry = n
				hasField = true
			}
		}
	}
}

func splitField(line []byte) (field, value []byte) {
	colon := bytes.IndexByte(line, ':')
	if colon < 0 {
		return line, nil
	}
	field = line[:colon]
	value = line[colon+1:]
	if len(value) > 0 && value[0] == ' ' {
		value = value[1:]
	}
	return field, value
}

func (r *Reader) readLine() ([]byte, error) {
	if r.lastWasCR {
		r.lastWasCR = false
		if b, err := r.br.Peek(1); err == nil && b[0] == '\n' {
			_, _ = r.br.Discard(1)
		}
	}

	*r.lineBuf = (*r.lineBuf)[:0]

	for {
		if r.br.Buffered() == 0 {
			if _, err := r.br.Peek(1); err != nil {
				if len(*r.lineBuf) > 0 {
					return *r.lineBuf, nil
				}
				return nil, err
			}
		}

		avail, _ := r.br.Peek(r.br.Buffered())
		idx := indexLineEnd(avail)
		if idx >= 0 {
			sep := avail[idx]
			var line []byte
			if len(*r.lineBuf) == 0 {
				line = avail[:idx]
			} else {
				if len(*r.lineBuf)+idx > r.maxEventSize {
					return nil, ErrEventTooLarge
				}
				*r.lineBuf = append(*r.lineBuf, avail[:idx]...)
				line = *r.lineBuf
			}
			_, _ = r.br.Discard(idx + 1)
			if sep == '\r' {
				if r.br.Buffered() > 0 {
					if b, err := r.br.Peek(1); err == nil && b[0] == '\n' {
						_, _ = r.br.Discard(1)
					}
				} else {
					r.lastWasCR = true
				}
			}
			return line, nil
		}

		if len(*r.lineBuf)+len(avail) > r.maxEventSize {
			return nil, ErrEventTooLarge
		}
		*r.lineBuf = append(*r.lineBuf, avail...)
		_, _ = r.br.Discard(len(avail))
	}
}

func indexLineEnd(b []byte) int {
	nl := bytes.IndexByte(b, '\n')
	cr := bytes.IndexByte(b, '\r')
	switch {
	case nl < 0:
		return cr
	case cr < 0:
		return nl
	case cr < nl:
		return cr
	default:
		return nl
	}
}

// Writer writes Server-Sent Events to an http.ResponseWriter and flushes
// after each event using http.ResponseController.
type Writer struct {
	w           http.ResponseWriter
	rc          *http.ResponseController
	headersSent bool
	buf         []byte
}

// NewWriter creates an SSE Writer wrapping w.
func NewWriter(w http.ResponseWriter) *Writer {
	return &Writer{
		w:   w,
		rc:  http.NewResponseController(w),
		buf: make([]byte, 0, 1024),
	}
}

func (w *Writer) ensureHeaders() {
	if w.headersSent {
		return
	}
	h := w.w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no")
	w.headersSent = true
}

// WriteData writes a data event and flushes the response.
func (w *Writer) WriteData(data []byte) error {
	w.ensureHeaders()
	w.buf = w.buf[:0]
	if bytes.IndexByte(data, '\n') < 0 {
		w.buf = append(w.buf, "data: "...)
		w.buf = append(w.buf, data...)
		w.buf = append(w.buf, "\n\n"...)
	} else {
		start := 0
		for i := 0; i <= len(data); i++ {
			if i == len(data) || data[i] == '\n' {
				w.buf = append(w.buf, "data: "...)
				w.buf = append(w.buf, data[start:i]...)
				w.buf = append(w.buf, '\n')
				start = i + 1
			}
		}
		w.buf = append(w.buf, '\n')
	}
	if _, err := w.w.Write(w.buf); err != nil {
		return err
	}
	return w.rc.Flush()
}

// WriteDone writes the terminal "data: [DONE]" event and flushes the response.
func (w *Writer) WriteDone() error {
	return w.WriteData(donePayload)
}

// WriteEvent writes a named SSE event ("event: <name>\ndata: <data>\n\n") and flushes.
func (w *Writer) WriteEvent(event string, data []byte) error {
	w.ensureHeaders()
	w.buf = w.buf[:0]
	if event != "" {
		w.buf = append(w.buf, "event: "...)
		w.buf = append(w.buf, event...)
		w.buf = append(w.buf, '\n')
	}
	w.buf = append(w.buf, "data: "...)
	w.buf = append(w.buf, data...)
	w.buf = append(w.buf, "\n\n"...)
	if _, err := w.w.Write(w.buf); err != nil {
		return err
	}
	return w.rc.Flush()
}

// WriteComment writes an SSE comment line (typically for keepalives) and flushes.
func (w *Writer) WriteComment(comment string) error {
	w.ensureHeaders()
	w.buf = w.buf[:0]
	w.buf = append(w.buf, ": "...)
	w.buf = append(w.buf, comment...)
	w.buf = append(w.buf, "\n\n"...)
	if _, err := w.w.Write(w.buf); err != nil {
		return err
	}
	return w.rc.Flush()
}
