package admin

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/fluxaro/tachyon/internal/store"
)

// TeamStore defines persistence operations for multi-tenant teams.
type TeamStore interface {
	CreateTeam(ctx context.Context, t *store.Team) error
	ListTeams(ctx context.Context) ([]store.Team, error)
}

type createTeamRequest struct {
	Name           string `json:"name"`
	BudgetMicroUSD int64  `json:"budget_micro_usd"`
}

func (h *Handler) handleListTeams(w http.ResponseWriter, r *http.Request) {
	if h.deps.Teams == nil {
		writeError(w, http.StatusServiceUnavailable, "server_error", "store_unavailable", "team store not configured")
		return
	}
	teams, err := h.deps.Teams.ListTeams(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "server_error", "list_teams_failed", "failed to list teams")
		return
	}
	if teams == nil {
		teams = []store.Team{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"teams": teams})
}

func (h *Handler) handleCreateTeam(w http.ResponseWriter, r *http.Request) {
	if h.deps.Teams == nil {
		writeError(w, http.StatusServiceUnavailable, "server_error", "store_unavailable", "team store not configured")
		return
	}
	var req createTeamRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", "invalid JSON request body")
		return
	}
	req.Name = strings.TrimSpace(req.Name)
	if req.Name == "" {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_name", "team name is required")
		return
	}
	if req.BudgetMicroUSD < 0 {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid_budget", "budget_micro_usd must be >= 0")
		return
	}
	team := &store.Team{
		Name:           req.Name,
		BudgetMicroUSD: req.BudgetMicroUSD,
	}
	if err := h.deps.Teams.CreateTeam(r.Context(), team); err != nil {
		writeError(w, http.StatusInternalServerError, "server_error", "create_team_failed", "failed to create team")
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"team": team})
}
