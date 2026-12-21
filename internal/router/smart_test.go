package router

import (
	"testing"

	"github.com/fluxaro/tachyon/internal/config"
)

func TestSmartRouterRules(t *testing.T) {
	t.Parallel()

	sr, err := NewSmartRouter(config.SmartRoutingConfig{
		Enabled: true,
		Rules: []config.SmartRoutingRule{
			{Name: "code-to-frontier", SourceModel: "auto", Regex: `(?i)\b(refactor|architecture)\b`, TargetModel: "claude-sonnet"},
			{Name: "short-to-mini", SourceModel: "auto", MaxTokens: 100, TargetModel: "gpt-4o-mini"},
			{Name: "long-to-frontier", SourceModel: "*", MinTokens: 500, TargetModel: "gpt-4o"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	if got := sr.Route("auto", 20, "hi there"); got != "gpt-4o-mini" {
		t.Fatalf("short prompt routed to %q, want gpt-4o-mini", got)
	}
	if got := sr.Route("auto", 20, "Please refactor this module"); got != "claude-sonnet" {
		t.Fatalf("code prompt routed to %q, want claude-sonnet", got)
	}
	if got := sr.Route("other", 600, "big context"); got != "gpt-4o" {
		t.Fatalf("long prompt routed to %q, want gpt-4o", got)
	}
	if got := sr.Route("other", 200, "medium"); got != "other" {
		t.Fatalf("unmatched prompt routed to %q, want other", got)
	}
}
