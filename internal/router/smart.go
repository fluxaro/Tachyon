package router

import (
	"fmt"
	"regexp"

	"github.com/fluxaro/tachyon/internal/config"
)

type compiledRule struct {
	name        string
	sourceModel string
	maxTokens   int
	minTokens   int
	re          *regexp.Regexp
	targetModel string
}

// SmartRouter evaluates configured prompt-routing rules to route simple or
// pattern-matched prompts to cheaper/local models or frontier models.
type SmartRouter struct {
	rules []compiledRule
}

// NewSmartRouter compiles cfg into a SmartRouter. Returns an error if any rule
// contains an invalid regular expression.
func NewSmartRouter(cfg config.SmartRoutingConfig) (*SmartRouter, error) {
	if !cfg.Enabled || len(cfg.Rules) == 0 {
		return &SmartRouter{}, nil
	}
	compiled := make([]compiledRule, 0, len(cfg.Rules))
	for _, r := range cfg.Rules {
		if r.TargetModel == "" {
			continue
		}
		var re *regexp.Regexp
		if r.Regex != "" {
			var err error
			re, err = regexp.Compile(r.Regex)
			if err != nil {
				return nil, fmt.Errorf("router: invalid smart_routing regex in rule %q: %w", r.Name, err)
			}
		}
		compiled = append(compiled, compiledRule{
			name:        r.Name,
			sourceModel: r.SourceModel,
			maxTokens:   r.MaxTokens,
			minTokens:   r.MinTokens,
			re:          re,
			targetModel: r.TargetModel,
		})
	}
	return &SmartRouter{rules: compiled}, nil
}

// Route returns the destination model alias for (model, promptTokens, promptText),
// or the original model if no rule matches.
func (sr *SmartRouter) Route(model string, promptTokens int, promptText string) string {
	if sr == nil || len(sr.rules) == 0 {
		return model
	}
	for _, r := range sr.rules {
		if r.sourceModel != "" && r.sourceModel != "*" && r.sourceModel != model {
			continue
		}
		if r.maxTokens > 0 && promptTokens > r.maxTokens {
			continue
		}
		if r.minTokens > 0 && promptTokens < r.minTokens {
			continue
		}
		if r.re != nil && !r.re.MatchString(promptText) {
			continue
		}
		return r.targetModel
	}
	return model
}
