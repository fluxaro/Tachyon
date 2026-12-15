package privacy

import (
	"strings"
	"testing"

	"github.com/fluxaro/tachyon/internal/provider"
)

func TestDetectorsPositiveAndNegative(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		detectors []string
		input     string
		wantMatch bool
		wantType  string
	}{
		{"email positive", nil, "contact alice@example.com today", true, "EMAIL"},
		{"email in url userinfo negative", nil, "visit https://user@example.com/path", false, ""},
		{"credit card luhn valid", nil, "card 4532-0151-1283-0366 ok", true, "CREDIT_CARD"},
		{"credit card luhn invalid", nil, "card 4532-0151-1283-0367 bad", false, ""},
		{"isbn negative", nil, "isbn 978-0-306-40615-7 book", false, ""},
		{"jwt positive", nil, "tok eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0In0.dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk", true, "JWT"},
		{"jwt negative", nil, "abc.def.ghi", false, ""},
		{"openai key", nil, "key sk-proj-abcdefghijklmnopqrstuvwxyz1234", true, "API_KEY"},
		{"anthropic key", nil, "key sk-ant-abcdefghijklmnopqrstuvwxyz1234", true, "API_KEY"},
		{"aws key", nil, "aws AKIAIOSFODNN7EXAMPLE", true, "API_KEY"},
		{"github key", nil, "gh ghp_1234567890abcdefghij1234567890", true, "API_KEY"},
		{"slack key", nil, "sl xoxb-1234567890-abcdefghij", true, "API_KEY"},
		{"google key", nil, "gg AIzaSyD-1234567890abcdefghijklmnopqrstu", true, "API_KEY"},
		{"bearer key", nil, "auth Bearer my_super_secret_token_value_123", true, "API_KEY"},
		{"private key block", nil, "-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAK\n-----END RSA PRIVATE KEY-----", true, "PRIVATE_KEY"},
		{"ssn positive", []string{"us_ssn"}, "ssn 123-45-6789", true, "US_SSN"},
		{"ssn invalid 000", []string{"us_ssn"}, "ssn 000-45-6789", false, ""},
		{"ssn invalid 666", []string{"us_ssn"}, "ssn 666-45-6789", false, ""},
		{"phone off by default", nil, "call +1-415-555-2671", false, ""},
		{"phone enabled", []string{"phone"}, "call +1-415-555-2671", true, "PHONE"},
		{"high entropy positive", []string{"high_entropy"}, "secret=aB9$kL2mN8pQ4rS7tU1vW5xY0zA3bC6d", true, "HIGH_ENTROPY"},
		{"high entropy url path negative", []string{"high_entropy"}, "GET /api/v1/organizations/members/settings", false, ""},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := NewRedactor(tc.detectors)
			out, m := r.Redact(tc.input)
			defer m.Release()

			if tc.wantMatch {
				if m.Len() == 0 || !strings.Contains(out, "[REDACTED_"+tc.wantType+"_1]") {
					t.Fatalf("expected %s match, got out=%q len=%d", tc.wantType, out, m.Len())
				}
			} else if out != tc.input || m.Len() != 0 {
				t.Fatalf("expected no match, got out=%q len=%d", out, m.Len())
			}
		})
	}
}

func TestDeterminismOverlapPriorityAndIsolation(t *testing.T) {
	t.Parallel()

	r := NewRedactor(nil)

	// Determinism: same email twice -> same placeholder; second email -> _2.
	out, m1 := r.Redact("a@example.com then b@example.com then a@example.com")
	if out != "[REDACTED_EMAIL_1] then [REDACTED_EMAIL_2] then [REDACTED_EMAIL_1]" {
		t.Fatalf("unexpected deterministic output: %q", out)
	}
	if orig, ok := m1.Lookup("[REDACTED_EMAIL_1]"); !ok || orig != "a@example.com" {
		t.Fatalf("Lookup failed: %q %v", orig, ok)
	}

	// Isolation: new request starts at _1 again.
	out2, m2 := r.Redact("b@example.com")
	if out2 != "[REDACTED_EMAIL_1]" {
		t.Fatalf("expected isolated mapping _1, got %q", out2)
	}
	m1.Release()
	if m1.Len() != 0 {
		t.Fatalf("expected Release() to clear mapping")
	}
	m2.Release()

	// Overlap priority: JWT (prio 2) wins over API_KEY (prio 3) when overlapping.
	jwtTok := "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0In0.dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
	ovOut, ovMap := r.Redact("Bearer " + jwtTok)
	defer ovMap.Release()
	if !strings.Contains(ovOut, "[REDACTED_JWT_1]") {
		t.Fatalf("expected JWT priority over Bearer, got %q", ovOut)
	}
}

func TestRedactMessagesPreservesStructure(t *testing.T) {
	t.Parallel()

	r := NewRedactor(nil)
	msgs := []provider.Message{
		{
			Role: "user",
			Content: provider.NewPartsContent(
				provider.ContentPart{Type: "text", Text: "email alice@example.com"},
				provider.ContentPart{Type: "image_url", ImageURL: &provider.ImageURL{URL: "https://example.com/a.png"}},
			),
		},
		{
			Role: "assistant",
			ToolCalls: []provider.ToolCall{{
				ID:   "call_1",
				Type: "function",
				Function: provider.FunctionCall{
					Name:      "lookup",
					Arguments: `{"email":"alice@example.com"}`,
				},
			}},
		},
	}

	redMsgs, m := r.RedactMessages(msgs)
	defer m.Release()

	if len(redMsgs) != 2 || redMsgs[0].Role != "user" || redMsgs[1].Role != "assistant" {
		t.Fatalf("structure altered: %+v", redMsgs)
	}
	parts := redMsgs[0].Content.Parts()
	if parts[0].Text != "email [REDACTED_EMAIL_1]" {
		t.Fatalf("part[0] = %q", parts[0].Text)
	}
	if parts[1].ImageURL.URL != "https://example.com/a.png" {
		t.Fatalf("image_url altered: %+v", parts[1].ImageURL)
	}
	if redMsgs[1].ToolCalls[0].Function.Arguments != `{"email":"[REDACTED_EMAIL_1]"}` {
		t.Fatalf("tool args = %q", redMsgs[1].ToolCalls[0].Function.Arguments)
	}
	// Caller slice must not be mutated.
	if msgs[0].Content.Parts()[0].Text != "email alice@example.com" {
		t.Fatalf("caller message mutated")
	}
}

func FuzzRedact(f *testing.F) {
	f.Add("hello alice@example.com and sk-proj-abcdefghijklmnopqrstuvwxyz1234")
	f.Add("no secrets here at all")
	f.Add("Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0In0.dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk")

	r := NewRedactor(nil)
	f.Fuzz(func(t *testing.T, input string) {
		out, m := r.Redact(input)
		defer m.Release()
		for ph := range m.placeholderToOrig {
			orig, _ := m.Lookup(ph)
			if orig != "" && strings.Contains(out, orig) {
				t.Fatalf("redacted output still contains secret %q", orig)
			}
		}
	})
}

func BenchmarkRedact1KB(b *testing.B) {
	r := NewRedactor(nil)
	text := strings.Repeat("hello world alice@example.com some benign text ", 20)
	b.ReportAllocs()
	for b.Loop() {
		_, m := r.Redact(text)
		m.Release()
	}
}

func BenchmarkRedact100KB(b *testing.B) {
	r := NewRedactor(nil)
	text := strings.Repeat("hello world alice@example.com some benign text ", 2000)
	b.ReportAllocs()
	for b.Loop() {
		_, m := r.Redact(text)
		m.Release()
	}
}

func BenchmarkRedactNoMatch1KB(b *testing.B) {
	r := NewRedactor(nil)
	text := strings.Repeat("just plain benign prose without secrets ", 25)
	b.ReportAllocs()
	for b.Loop() {
		_, m := r.Redact(text)
		m.Release()
	}
}
