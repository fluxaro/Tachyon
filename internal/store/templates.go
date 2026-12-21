package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// PromptTemplate represents a named, versioned system prompt template.
type PromptTemplate struct {
	ID           string    `json:"id"`
	Name         string    `json:"name"`
	Version      int       `json:"version"`
	SystemPrompt string    `json:"system_prompt"`
	CreatedAt    time.Time `json:"created_at"`
}

// CreateTemplate inserts a new version of name, auto-incrementing version.
func (s *PGStore) CreateTemplate(ctx context.Context, name, systemPrompt string) (*PromptTemplate, error) {
	var t PromptTemplate
	err := s.pool.QueryRow(ctx, `
		INSERT INTO prompt_templates (name, version, system_prompt)
		VALUES (
			$1,
			COALESCE((SELECT MAX(version) FROM prompt_templates WHERE name = $1), 0) + 1,
			$2
		)
		RETURNING id::text, name, version, system_prompt, created_at
	`, name, systemPrompt).Scan(&t.ID, &t.Name, &t.Version, &t.SystemPrompt, &t.CreatedAt)
	if err != nil {
		return nil, fmt.Errorf("store: create template: %w", err)
	}
	return &t, nil
}

// GetTemplate fetches a template by name and version (or latest when version <= 0).
func (s *PGStore) GetTemplate(ctx context.Context, name string, version int) (*PromptTemplate, error) {
	var t PromptTemplate
	var err error
	if version > 0 {
		err = s.pool.QueryRow(ctx, `
			SELECT id::text, name, version, system_prompt, created_at
			FROM prompt_templates
			WHERE name = $1 AND version = $2
		`, name, version).Scan(&t.ID, &t.Name, &t.Version, &t.SystemPrompt, &t.CreatedAt)
	} else {
		err = s.pool.QueryRow(ctx, `
			SELECT id::text, name, version, system_prompt, created_at
			FROM prompt_templates
			WHERE name = $1
			ORDER BY version DESC
			LIMIT 1
		`, name).Scan(&t.ID, &t.Name, &t.Version, &t.SystemPrompt, &t.CreatedAt)
	}
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("store: get template: %w", err)
	}
	return &t, nil
}

// ListTemplates returns all prompt templates ordered by name ascending, version descending.
func (s *PGStore) ListTemplates(ctx context.Context) ([]PromptTemplate, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id::text, name, version, system_prompt, created_at
		FROM prompt_templates
		ORDER BY name ASC, version DESC
	`)
	if err != nil {
		return nil, fmt.Errorf("store: list templates: %w", err)
	}
	defer rows.Close()

	var out []PromptTemplate
	for rows.Next() {
		var t PromptTemplate
		if err := rows.Scan(&t.ID, &t.Name, &t.Version, &t.SystemPrompt, &t.CreatedAt); err != nil {
			return nil, fmt.Errorf("store: scan template: %w", err)
		}
		out = append(out, t)
	}
	return out, rows.Err()
}
