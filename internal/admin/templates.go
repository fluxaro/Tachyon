package admin

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/fluxaro/tachyon/internal/store"
)

// TemplateStore defines persistence operations for versioned prompt templates.
type TemplateStore interface {
	CreateTemplate(ctx context.Context, name, systemPrompt string) (*store.PromptTemplate, error)
	ListTemplates(ctx context.Context) ([]store.PromptTemplate, error)
}

type createTemplateRequest struct {
	Name         string `json:"name"`
	SystemPrompt string `json:"system_prompt"`
}

func (h *Handler) handleListTemplates(w http.ResponseWriter, r *http.Request) {
	if h.deps.Templates == nil {
		writeError(w, http.StatusServiceUnavailable, "server_error", "store_unavailable", "template store not configured")
		return
	}
	items, err := h.deps.Templates.ListTemplates(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "server_error", "list_templates_failed", "failed to list templates")
		return
	}
	if items == nil {
		items = []store.PromptTemplate{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"templates": items})
}

func (h *Handler) handleCreateTemplate(w http.ResponseWriter, r *http.Request) {
	if h.deps.Templates == nil {
		writeError(w, http.StatusServiceUnavailable, "server_error", "store_unavailable", "template store not configured")
		return
	}
	var req createTemplateRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", "invalid JSON request body")
		return
	}
	req.Name = strings.TrimSpace(req.Name)
	if req.Name == "" || req.SystemPrompt == "" {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_template", "name and system_prompt are required")
		return
	}
	tpl, err := h.deps.Templates.CreateTemplate(r.Context(), req.Name, req.SystemPrompt)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "server_error", "create_template_failed", "failed to create template")
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"template": tpl})
}
