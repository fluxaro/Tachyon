// Package privacy provides deterministic PII and secret redaction for prompts
// and messages, producing request-scoped placeholder mappings.
package privacy

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"github.com/fluxaro/tachyon/internal/provider"
)

// Mapping holds a request-scoped bidirectional map between redaction
// placeholders and original sensitive values. Never log or share across requests.
type Mapping struct {
	placeholderToOrig map[string]string
	origToPlaceholder map[string]string
	typeCounts        map[string]int
}

// NewMapping creates an empty request-scoped Mapping.
func NewMapping() *Mapping {
	return &Mapping{
		placeholderToOrig: make(map[string]string),
		origToPlaceholder: make(map[string]string),
		typeCounts:        make(map[string]int),
	}
}

func (m *Mapping) getOrAssign(typ, orig string) string {
	if ph, ok := m.origToPlaceholder[orig]; ok {
		return ph
	}
	m.typeCounts[typ]++
	ph := fmt.Sprintf("[REDACTED_%s_%d]", typ, m.typeCounts[typ])
	m.origToPlaceholder[orig] = ph
	m.placeholderToOrig[ph] = orig
	return ph
}

// Lookup returns the original value for placeholder if present.
func (m *Mapping) Lookup(placeholder string) (string, bool) {
	if m == nil {
		return "", false
	}
	v, ok := m.placeholderToOrig[placeholder]
	return v, ok
}

// Len returns the number of distinct redacted values in the mapping.
func (m *Mapping) Len() int {
	if m == nil {
		return 0
	}
	return len(m.placeholderToOrig)
}

// Release clears all stored secrets from the mapping.
func (m *Mapping) Release() {
	if m == nil {
		return
	}
	clear(m.placeholderToOrig)
	clear(m.origToPlaceholder)
	clear(m.typeCounts)
}

// Redactor detects and replaces PII and secrets in text and chat messages.
type Redactor struct {
	detectors   []detector
	highEntropy bool
}

// NewRedactor creates a Redactor with the given detector names enabled.
// If enabled is empty, DefaultDetectors() are used.
func NewRedactor(enabled []string) *Redactor {
	if len(enabled) == 0 {
		enabled = DefaultDetectors()
	}
	set := make(map[string]bool, len(enabled))
	for _, name := range enabled {
		set[strings.ToLower(strings.TrimSpace(name))] = true
	}

	var active []detector
	for _, d := range allDetectors {
		if set[d.name] {
			active = append(active, d)
		}
	}
	return &Redactor{
		detectors:   active,
		highEntropy: set["high_entropy"],
	}
}

// Redact replaces sensitive values in text with deterministic placeholders and
// returns the redacted string along with a new request-scoped Mapping.
func (r *Redactor) Redact(text string) (string, *Mapping) {
	m := NewMapping()
	return r.RedactWithMapping(text, m), m
}

// RedactStrings returns a copy of inputs with sensitive values redacted under
// a single shared Mapping.
func (r *Redactor) RedactStrings(inputs []string) ([]string, *Mapping) {
	m := NewMapping()
	if len(inputs) == 0 || r == nil {
		return inputs, m
	}
	out := make([]string, len(inputs))
	for i, in := range inputs {
		out[i] = r.RedactWithMapping(in, m)
	}
	return out, m
}

// RedactWithMapping redacts text using an existing Mapping so identical secrets
// across multiple strings receive identical placeholders.
func (r *Redactor) RedactWithMapping(text string, m *Mapping) string {
	if r == nil || text == "" || !r.mightMatch(text) {
		return text
	}

	var spans []matchSpan
	for _, d := range r.detectors {
		locs := d.re.FindAllStringIndex(text, -1)
		for _, loc := range locs {
			start, end := loc[0], loc[1]
			if d.validate != nil && !d.validate(text, start, end) {
				continue
			}
			spans = append(spans, matchSpan{
				start:    start,
				end:      end,
				typ:      d.typ,
				priority: d.priority,
			})
		}
	}
	if r.highEntropy {
		spans = append(spans, findHighEntropyMatches(text, 8)...)
	}
	if len(spans) == 0 {
		return text
	}

	// Select non-overlapping spans in priority order (leftmost-longest breaks ties).
	slices.SortFunc(spans, func(a, b matchSpan) int {
		if c := cmp.Compare(a.priority, b.priority); c != 0 {
			return c
		}
		if c := cmp.Compare(a.start, b.start); c != 0 {
			return c
		}
		return cmp.Compare(b.end-b.start, a.end-a.start)
	})

	selected := make([]matchSpan, 0, len(spans))
	for _, sp := range spans {
		overlaps := false
		for _, sel := range selected {
			if sp.start < sel.end && sel.start < sp.end {
				overlaps = true
				break
			}
		}
		if !overlaps {
			selected = append(selected, sp)
		}
	}

	slices.SortFunc(selected, func(a, b matchSpan) int {
		return cmp.Compare(a.start, b.start)
	})

	var b strings.Builder
	b.Grow(len(text))
	cursor := 0
	for _, sp := range selected {
		b.WriteString(text[cursor:sp.start])
		b.WriteString(m.getOrAssign(sp.typ, text[sp.start:sp.end]))
		cursor = sp.end
	}
	b.WriteString(text[cursor:])
	return b.String()
}

// RedactMessages returns a copy of msgs with text content and tool-call
// arguments redacted under a single shared Mapping, preserving message roles,
// structure, and non-text parts.
func (r *Redactor) RedactMessages(msgs []provider.Message) ([]provider.Message, *Mapping) {
	m := NewMapping()
	if len(msgs) == 0 || r == nil {
		return msgs, m
	}

	out := make([]provider.Message, len(msgs))
	for i, msg := range msgs {
		cp := msg
		if msg.Content.IsParts() {
			parts := msg.Content.Parts()
			for j := range parts {
				if parts[j].Type == "text" && parts[j].Text != "" {
					parts[j].Text = r.RedactWithMapping(parts[j].Text, m)
				}
			}
			cp.Content = provider.NewPartsContent(parts...)
		} else if txt := msg.Content.Text(); txt != "" {
			cp.Content = provider.NewTextContent(r.RedactWithMapping(txt, m))
		}

		if len(msg.ToolCalls) > 0 {
			tcs := make([]provider.ToolCall, len(msg.ToolCalls))
			copy(tcs, msg.ToolCalls)
			for j := range tcs {
				if tcs[j].Function.Arguments != "" {
					tcs[j].Function.Arguments = r.RedactWithMapping(tcs[j].Function.Arguments, m)
				}
			}
			cp.ToolCalls = tcs
		}
		out[i] = cp
	}
	return out, m
}

func (r *Redactor) mightMatch(s string) bool {
	if r.highEntropy && len(s) >= highEntropyMinLen {
		return true
	}
	digitRun := 0
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b >= '0' && b <= '9' {
			digitRun++
			if digitRun >= 3 {
				return true
			}
			continue
		}
		digitRun = 0
		switch b {
		case '@', '-', 'B', 'e', 's', 'A', 'g', 'x':
			return true
		}
	}
	return false
}
