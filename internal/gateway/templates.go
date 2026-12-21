package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/fluxaro/tachyon/internal/auth"
	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/store"
)

// TemplateResolver fetches named, versioned prompt templates for request injection.
type TemplateResolver interface {
	GetTemplate(ctx context.Context, name string, version int) (*store.PromptTemplate, error)
}

type templateSpec struct {
	ID        string            `json:"id"`
	Version   int               `json:"version,omitempty"`
	Variables map[string]string `json:"variables,omitempty"`
}

func (s *Server) applyPromptTemplate(ctx context.Context, req *provider.ChatRequest) error {
	if len(req.Extra) == 0 {
		return nil
	}
	var spec templateSpec
	hasTemplate := false

	if raw, ok := req.Extra["template"]; ok {
		if err := json.Unmarshal(raw, &spec); err != nil || spec.ID == "" {
			return fmt.Errorf("invalid template specification")
		}
		hasTemplate = true
	} else if rawID, ok := req.Extra["template_id"]; ok {
		if err := json.Unmarshal(rawID, &spec.ID); err != nil || spec.ID == "" {
			return fmt.Errorf("invalid template_id")
		}
		if rawVars, ok := req.Extra["template_variables"]; ok {
			_ = json.Unmarshal(rawVars, &spec.Variables)
		}
		hasTemplate = true
	}

	if !hasTemplate {
		return nil
	}
	delete(req.Extra, "template")
	delete(req.Extra, "template_id")
	delete(req.Extra, "template_variables")

	if s.templates == nil {
		return fmt.Errorf("prompt templates are not configured")
	}
	tpl, err := s.templates.GetTemplate(ctx, spec.ID, spec.Version)
	if err != nil {
		return fmt.Errorf("template %q not found", spec.ID)
	}

	rendered := tpl.SystemPrompt
	for k, v := range spec.Variables {
		rendered = strings.ReplaceAll(rendered, "{{"+k+"}}", v)
	}
	req.Messages = auth.InjectSystemPrompt(req.Messages, rendered)
	return nil
}
