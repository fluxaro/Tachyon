package privacy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/fluxaro/tachyon/internal/config"
	"github.com/fluxaro/tachyon/internal/provider"
)

var defaultInjectionPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)\b(ignore|disregard|forget)\s+(all\s+)?(previous|prior|above)\s+(instructions|prompts|rules)\b`),
	regexp.MustCompile(`(?i)\b(reveal|print|output|show)\s+(me\s+)?(your|the)\s+system\s+prompt\b`),
	regexp.MustCompile(`(?i)\byou\s+are\s+now\s+(DAN|jailbroken|unrestricted)\b`),
}

// GuardrailResult describes the outcome of a content policy check.
type GuardrailResult struct {
	Allowed bool
	Rule    string
	Reason  string
}

// Guardrails enforces prompt-injection detection, keyword/pattern blocking, and
// optional external moderation webhook checks before upstream forwarding.
type Guardrails struct {
	enabled         bool
	blockInjection  bool
	blockedKeywords []string
	blockedPatterns []*regexp.Regexp
	webhookURL      string
	failOpen        bool
	client          *http.Client
}

// NewGuardrails compiles cfg into a Guardrails evaluator.
func NewGuardrails(cfg config.GuardrailsConfig) (*Guardrails, error) {
	if !cfg.Enabled {
		return &Guardrails{enabled: false}, nil
	}
	kws := make([]string, 0, len(cfg.BlockedKeywords))
	for _, k := range cfg.BlockedKeywords {
		if t := strings.ToLower(strings.TrimSpace(k)); t != "" {
			kws = append(kws, t)
		}
	}
	pats := make([]*regexp.Regexp, 0, len(cfg.BlockedPatterns))
	for _, p := range cfg.BlockedPatterns {
		re, err := regexp.Compile(p)
		if err != nil {
			return nil, fmt.Errorf("privacy: invalid guardrail pattern %q: %w", p, err)
		}
		pats = append(pats, re)
	}
	return &Guardrails{
		enabled:         true,
		blockInjection:  cfg.BlockPromptInjection,
		blockedKeywords: kws,
		blockedPatterns: pats,
		webhookURL:      strings.TrimSpace(cfg.ExternalWebhookURL),
		failOpen:        cfg.FailOpen,
		client:          &http.Client{Timeout: 2 * time.Second},
	}, nil
}

// CheckMessages evaluates chat messages against configured guardrails.
func (g *Guardrails) CheckMessages(ctx context.Context, model string, msgs []provider.Message) GuardrailResult {
	if g == nil || !g.enabled {
		return GuardrailResult{Allowed: true}
	}
	texts := make([]string, 0, len(msgs))
	for _, m := range msgs {
		if txt := m.Content.Text(); txt != "" {
			texts = append(texts, txt)
		}
	}
	return g.CheckTexts(ctx, model, texts)
}

// CheckTexts evaluates plain text inputs against configured guardrails.
func (g *Guardrails) CheckTexts(ctx context.Context, model string, texts []string) GuardrailResult {
	if g == nil || !g.enabled {
		return GuardrailResult{Allowed: true}
	}
	for _, txt := range texts {
		if g.blockInjection {
			for _, re := range defaultInjectionPatterns {
				if re.MatchString(txt) {
					return GuardrailResult{
						Allowed: false,
						Rule:    "prompt_injection",
						Reason:  "request blocked by prompt-injection policy",
					}
				}
			}
		}
		lower := strings.ToLower(txt)
		for _, kw := range g.blockedKeywords {
			if strings.Contains(lower, kw) {
				return GuardrailResult{
					Allowed: false,
					Rule:    "blocked_keyword",
					Reason:  "request blocked by content keyword policy",
				}
			}
		}
		for _, re := range g.blockedPatterns {
			if re.MatchString(txt) {
				return GuardrailResult{
					Allowed: false,
					Rule:    "blocked_pattern",
					Reason:  "request blocked by content pattern policy",
				}
			}
		}
	}
	if g.webhookURL != "" {
		return g.checkWebhook(ctx, model, texts)
	}
	return GuardrailResult{Allowed: true}
}

func (g *Guardrails) checkWebhook(ctx context.Context, model string, texts []string) GuardrailResult {
	payload, err := json.Marshal(map[string]any{"model": model, "texts": texts})
	if err != nil {
		if g.failOpen {
			return GuardrailResult{Allowed: true}
		}
		return GuardrailResult{Allowed: false, Rule: "external_moderation", Reason: "moderation check failed"}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.webhookURL, bytes.NewReader(payload))
	if err != nil {
		if g.failOpen {
			return GuardrailResult{Allowed: true}
		}
		return GuardrailResult{Allowed: false, Rule: "external_moderation", Reason: "moderation check failed"}
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := g.client.Do(req)
	if err != nil {
		if g.failOpen {
			return GuardrailResult{Allowed: true}
		}
		return GuardrailResult{Allowed: false, Rule: "external_moderation", Reason: "moderation service unavailable"}
	}
	defer func() { _ = resp.Body.Close() }()
	var out struct {
		Allowed bool   `json:"allowed"`
		Reason  string `json:"reason"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		if g.failOpen {
			return GuardrailResult{Allowed: true}
		}
		return GuardrailResult{Allowed: false, Rule: "external_moderation", Reason: "invalid moderation response"}
	}
	if !out.Allowed {
		reason := out.Reason
		if reason == "" {
			reason = "request blocked by external moderation policy"
		}
		return GuardrailResult{Allowed: false, Rule: "external_moderation", Reason: reason}
	}
	return GuardrailResult{Allowed: true}
}
