package privacy

import (
	"strings"
	"unicode/utf8"
)

// Rehydrator incrementally replaces redaction placeholders with their original
// values across streamed text deltas, holding back only a bounded prefix when
// a trailing '[' could begin a placeholder in the Mapping.
type Rehydrator struct {
	mapping *Mapping
	maxLen  int
	buf     string
}

// NewRehydrator creates a Rehydrator for m.
func NewRehydrator(m *Mapping) *Rehydrator {
	maxLen := 0
	if m != nil {
		for ph := range m.placeholderToOrig {
			if len(ph) > maxLen {
				maxLen = len(ph)
			}
		}
	}
	return &Rehydrator{
		mapping: m,
		maxLen:  maxLen,
	}
}

// Push appends delta and returns the prefix that is safe to emit immediately,
// holding back any partial placeholder prefix or incomplete trailing UTF-8 rune.
func (r *Rehydrator) Push(delta string) string {
	if r == nil || r.mapping == nil || r.mapping.Len() == 0 {
		return delta
	}
	if delta == "" && r.buf == "" {
		return ""
	}

	s := r.buf + delta
	r.buf = ""

	// Hold back any incomplete trailing UTF-8 sequence (at most 3 bytes).
	utf8Cut := safeUTF8Cutoff(s)
	incompleteUTF8 := s[utf8Cut:]
	s = s[:utf8Cut]

	holdFrom := len(s)
	if idx := strings.LastIndexByte(s, '['); idx >= 0 {
		tail := s[idx:]
		if len(tail) < r.maxLen && r.isPlaceholderPrefix(tail) {
			holdFrom = idx
		}
	}

	emit := s[:holdFrom]
	r.buf = s[holdFrom:] + incompleteUTF8
	if emit == "" {
		return ""
	}
	return replaceKnownPlaceholders(emit, r.mapping, r.maxLen)
}

// Flush emits any remaining held text, replacing any complete known placeholders
// and returning unterminated text verbatim.
func (r *Rehydrator) Flush() string {
	if r == nil || r.buf == "" {
		return ""
	}
	rem := r.buf
	r.buf = ""
	if r.mapping == nil || r.mapping.Len() == 0 {
		return rem
	}
	return replaceKnownPlaceholders(rem, r.mapping, r.maxLen)
}

// RehydrateText replaces all known placeholders in text using m.
// When m is nil or empty, it returns text unchanged without allocating.
func RehydrateText(text string, m *Mapping) string {
	if m == nil || m.Len() == 0 || text == "" {
		return text
	}
	maxLen := 0
	for ph := range m.placeholderToOrig {
		if len(ph) > maxLen {
			maxLen = len(ph)
		}
	}
	return replaceKnownPlaceholders(text, m, maxLen)
}

func (r *Rehydrator) isPlaceholderPrefix(tail string) bool {
	for ph := range r.mapping.placeholderToOrig {
		if strings.HasPrefix(ph, tail) {
			return true
		}
	}
	return false
}

func safeUTF8Cutoff(s string) int {
	n := len(s)
	if n == 0 {
		return 0
	}
	// Check up to the last 3 bytes for an incomplete multi-byte rune start.
	start := max(0, n-utf8.UTFMax+1)
	for i := n - 1; i >= start; i-- {
		if utf8.RuneStart(s[i]) {
			if utf8.FullRuneInString(s[i:]) {
				return n
			}
			return i
		}
	}
	return n
}

func replaceKnownPlaceholders(s string, m *Mapping, maxLen int) string {
	if !strings.ContainsRune(s, '[') {
		return s
	}
	var b strings.Builder
	wrote := false
	i := 0
	for i < len(s) {
		rel := strings.IndexByte(s[i:], '[')
		if rel < 0 {
			if wrote {
				b.WriteString(s[i:])
			}
			break
		}
		pos := i + rel
		limit := min(len(s), pos+maxLen)
		closeRel := strings.IndexByte(s[pos:limit], ']')
		if closeRel > 0 {
			cand := s[pos : pos+closeRel+1]
			if orig, ok := m.Lookup(cand); ok {
				if !wrote {
					b.Grow(len(s))
					b.WriteString(s[:pos])
					wrote = true
				} else {
					b.WriteString(s[i:pos])
				}
				b.WriteString(orig)
				i = pos + closeRel + 1
				continue
			}
		}
		if wrote {
			b.WriteString(s[i : pos+1])
		}
		i = pos + 1
	}
	if !wrote {
		return s
	}
	return b.String()
}
