package admin

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/fluxaro/tachyon/internal/auth"
	"github.com/fluxaro/tachyon/internal/store"
)

// KeyStore is the consumer-side persistence interface for virtual key management.
type KeyStore interface {
	Create(ctx context.Context, k *store.VirtualKey) error
	List(ctx context.Context) ([]store.VirtualKey, error)
	Revoke(ctx context.Context, id string) error
	UpdateVirtualKey(ctx context.Context, p store.UpdateVirtualKeyPatch) (*store.VirtualKey, error)
}

// AuthInvalidator evicts modified or revoked keys from the auth cache.
type AuthInvalidator interface {
	Invalidate(keyID string)
}

type keyDTO struct {
	ID             string          `json:"id"`
	Name           string          `json:"name"`
	KeyPrefix      string          `json:"key_prefix"`
	AllowedModels  []string        `json:"allowed_models"`
	RPMLimit       int             `json:"rpm_limit"`
	TPMLimit       int             `json:"tpm_limit"`
	BudgetMicroUSD int64           `json:"budget_micro_usd"`
	SpentMicroUSD  int64           `json:"spent_micro_usd"`
	CacheNamespace string          `json:"cache_namespace,omitempty"`
	AuditEnabled   bool            `json:"audit_enabled"`
	TeamID         string          `json:"team_id,omitempty"`
	ExpiresAt      *time.Time      `json:"expires_at,omitempty"`
	RevokedAt      *time.Time      `json:"revoked_at,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	Metadata       json.RawMessage `json:"metadata,omitempty"`
}

func toKeyDTO(k store.VirtualKey) keyDTO {
	models := k.AllowedModels
	if models == nil {
		models = []string{}
	}
	return keyDTO{
		ID:             k.ID,
		Name:           k.Name,
		KeyPrefix:      k.KeyPrefix,
		AllowedModels:  models,
		RPMLimit:       k.RPMLimit,
		TPMLimit:       k.TPMLimit,
		BudgetMicroUSD: k.BudgetMicroUSD,
		SpentMicroUSD:  k.SpentMicroUSD,
		CacheNamespace: k.CacheNamespace,
		AuditEnabled:   k.AuditEnabled,
		TeamID:         k.TeamID,
		ExpiresAt:      k.ExpiresAt,
		RevokedAt:      k.RevokedAt,
		CreatedAt:      k.CreatedAt,
		Metadata:       k.Metadata,
	}
}

type createKeyRequest struct {
	Name           string          `json:"name"`
	AllowedModels  []string        `json:"allowed_models"`
	RPMLimit       int             `json:"rpm_limit"`
	TPMLimit       int             `json:"tpm_limit"`
	BudgetMicroUSD int64           `json:"budget_micro_usd"`
	SystemPrompt   string          `json:"system_prompt,omitempty"`
	CacheNamespace string          `json:"cache_namespace,omitempty"`
	AuditEnabled   bool            `json:"audit_enabled,omitempty"`
	TeamID         string          `json:"team_id,omitempty"`
	ExpiresIn      string          `json:"expires_in,omitempty"`
	ExpiresAt      *time.Time      `json:"expires_at,omitempty"`
	Metadata       json.RawMessage `json:"metadata,omitempty"`
}

type createKeyResponse struct {
	Key    string `json:"key"`
	Record keyDTO `json:"record"`
}

type patchKeyRequest struct {
	AllowedModels  *[]string  `json:"allowed_models,omitempty"`
	RPMLimit       *int       `json:"rpm_limit,omitempty"`
	TPMLimit       *int       `json:"tpm_limit,omitempty"`
	BudgetMicroUSD *int64     `json:"budget_micro_usd,omitempty"`
	AuditEnabled   *bool      `json:"audit_enabled,omitempty"`
	ExpiresAt      *time.Time `json:"expires_at,omitempty"`
	ClearExpiry    bool       `json:"clear_expiry,omitempty"`
}

func (h *Handler) handleListKeys(w http.ResponseWriter, r *http.Request) {
	if h.deps.Keys == nil {
		writeError(w, http.StatusServiceUnavailable, "server_error", "store_unavailable", "key store not configured")
		return
	}
	keys, err := h.deps.Keys.List(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "server_error", "list_keys_failed", "failed to list virtual keys")
		return
	}
	teamFilter := strings.TrimSpace(r.URL.Query().Get("team_id"))
	out := make([]keyDTO, 0, len(keys))
	for _, k := range keys {
		if teamFilter != "" && k.TeamID != teamFilter {
			continue
		}
		out = append(out, toKeyDTO(k))
	}
	writeJSON(w, http.StatusOK, map[string]any{"keys": out})
}

func (h *Handler) handleCreateKey(w http.ResponseWriter, r *http.Request) {
	if h.deps.Keys == nil {
		writeError(w, http.StatusServiceUnavailable, "server_error", "store_unavailable", "key store not configured")
		return
	}

	var req createKeyRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", "invalid JSON request body")
		return
	}

	req.Name = strings.TrimSpace(req.Name)
	if req.Name == "" {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_name", "name is required")
		return
	}
	if req.RPMLimit < 0 || req.TPMLimit < 0 || req.BudgetMicroUSD < 0 {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_limits", "limits and budget must be >= 0")
		return
	}

	expiresAt := req.ExpiresAt
	if req.ExpiresIn != "" {
		d, err := time.ParseDuration(req.ExpiresIn)
		if err != nil || d <= 0 {
			writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_expires_in", "expires_in must be a positive duration")
			return
		}
		exp := h.clock().UTC().Add(d)
		expiresAt = &exp
	}

	plain, prefix, hash, err := auth.GenerateKey()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "server_error", "keygen_failed", "failed to generate key")
		return
	}

	vk := &store.VirtualKey{
		Name:           req.Name,
		KeyPrefix:      prefix,
		KeyHash:        hash,
		AllowedModels:  req.AllowedModels,
		RPMLimit:       req.RPMLimit,
		TPMLimit:       req.TPMLimit,
		BudgetMicroUSD: req.BudgetMicroUSD,
		SystemPrompt:   req.SystemPrompt,
		CacheNamespace: req.CacheNamespace,
		AuditEnabled:   req.AuditEnabled,
		TeamID:         strings.TrimSpace(req.TeamID),
		ExpiresAt:      expiresAt,
		Metadata:       req.Metadata,
	}
	if err := h.deps.Keys.Create(r.Context(), vk); err != nil {
		writeError(w, http.StatusInternalServerError, "server_error", "create_key_failed", "failed to create virtual key")
		return
	}

	writeJSON(w, http.StatusCreated, createKeyResponse{
		Key:    plain,
		Record: toKeyDTO(*vk),
	})
}

func (h *Handler) handleRevokeKey(w http.ResponseWriter, r *http.Request) {
	if h.deps.Keys == nil {
		writeError(w, http.StatusServiceUnavailable, "server_error", "store_unavailable", "key store not configured")
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_id", "key id is required")
		return
	}
	if err := h.deps.Keys.Revoke(r.Context(), id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "invalid_request_error", "not_found", "virtual key not found")
			return
		}
		writeError(w, http.StatusInternalServerError, "server_error", "revoke_key_failed", "failed to revoke virtual key")
		return
	}
	if h.deps.AuthCache != nil {
		h.deps.AuthCache.Invalidate(id)
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "revoked", "id": id})
}

func (h *Handler) handlePatchKey(w http.ResponseWriter, r *http.Request) {
	if h.deps.Keys == nil {
		writeError(w, http.StatusServiceUnavailable, "server_error", "store_unavailable", "key store not configured")
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_id", "key id is required")
		return
	}

	var req patchKeyRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", "invalid JSON request body")
		return
	}
	if req.RPMLimit != nil && *req.RPMLimit < 0 {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_limits", "rpm_limit must be >= 0")
		return
	}
	if req.TPMLimit != nil && *req.TPMLimit < 0 {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_limits", "tpm_limit must be >= 0")
		return
	}
	if req.BudgetMicroUSD != nil && *req.BudgetMicroUSD < 0 {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_limits", "budget_micro_usd must be >= 0")
		return
	}

	updated, err := h.deps.Keys.UpdateVirtualKey(r.Context(), store.UpdateVirtualKeyPatch{
		ID:             id,
		AllowedModels:  req.AllowedModels,
		RPMLimit:       req.RPMLimit,
		TPMLimit:       req.TPMLimit,
		BudgetMicroUSD: req.BudgetMicroUSD,
		AuditEnabled:   req.AuditEnabled,
		ExpiresAt:      req.ExpiresAt,
		ClearExpiry:    req.ClearExpiry,
	})
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "invalid_request_error", "not_found", "virtual key not found")
			return
		}
		writeError(w, http.StatusBadRequest, "invalid_request_error", "update_key_failed", err.Error())
		return
	}
	if h.deps.AuthCache != nil {
		h.deps.AuthCache.Invalidate(id)
	}
	writeJSON(w, http.StatusOK, map[string]any{"record": toKeyDTO(*updated)})
}
