package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Team represents a multi-tenant team/organization for scoping virtual keys.
type Team struct {
	ID             string    `json:"id"`
	Name           string    `json:"name"`
	BudgetMicroUSD int64     `json:"budget_micro_usd"`
	CreatedAt      time.Time `json:"created_at"`
}

// CreateTeam inserts a new team record and populates ID and CreatedAt.
func (s *PGStore) CreateTeam(ctx context.Context, t *Team) error {
	err := s.pool.QueryRow(ctx, `
		INSERT INTO teams (name, budget_micro_usd)
		VALUES ($1, $2)
		RETURNING id::text, created_at
	`, t.Name, t.BudgetMicroUSD).Scan(&t.ID, &t.CreatedAt)
	if err != nil {
		return fmt.Errorf("store: create team: %w", err)
	}
	return nil
}

// ListTeams returns all teams ordered by name ascending.
func (s *PGStore) ListTeams(ctx context.Context) ([]Team, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id::text, name, budget_micro_usd, created_at
		FROM teams
		ORDER BY name ASC
	`)
	if err != nil {
		return nil, fmt.Errorf("store: list teams: %w", err)
	}
	defer rows.Close()

	var out []Team
	for rows.Next() {
		var t Team
		if err := rows.Scan(&t.ID, &t.Name, &t.BudgetMicroUSD, &t.CreatedAt); err != nil {
			return nil, fmt.Errorf("store: scan team: %w", err)
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// GetTeam looks up a team by ID.
func (s *PGStore) GetTeam(ctx context.Context, id string) (*Team, error) {
	var t Team
	err := s.pool.QueryRow(ctx, `
		SELECT id::text, name, budget_micro_usd, created_at
		FROM teams
		WHERE id = $1::uuid
	`, id).Scan(&t.ID, &t.Name, &t.BudgetMicroUSD, &t.CreatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("store: get team: %w", err)
	}
	return &t, nil
}
