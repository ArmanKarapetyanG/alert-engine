// Package repository holds the SQL of the rules domain.
package repository

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ArmanKarapetyanG/alert-engine/app/rule"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule/condition"
)

const selectSQL = `SELECT id, user_id, name, symbols, condition FROM rules`

// Repository stores rules in PostgreSQL.
type Repository struct {
	pool   *pgxpool.Pool
	logger *slog.Logger
}

// New returns a repository on pool.
func New(pool *pgxpool.Pool, logger *slog.Logger) *Repository {
	return &Repository{pool: pool, logger: logger}
}

// Create stores r and sets its ID.
func (r *Repository) Create(ctx context.Context, rl *rule.Rule) error {
	cond, err := rl.Condition.MarshalJSON()
	if err != nil {
		return fmt.Errorf("encode condition: %w", err)
	}

	err = r.pool.QueryRow(ctx,
		`INSERT INTO rules (user_id, name, symbols, condition) VALUES ($1, $2, $3, $4::json) RETURNING id`,
		rl.UserID, rl.Name, rl.Symbols, string(cond)).Scan(&rl.ID)
	if err != nil {
		return fmt.Errorf("insert rule: %w", err)
	}

	return nil
}

// List returns the rules of a user ordered by id.
func (r *Repository) List(ctx context.Context, userID string) ([]rule.Rule, error) {
	return r.query(ctx, selectSQL+` WHERE user_id = $1 ORDER BY id`, userID)
}

// All returns every rule ordered by id: the engines load it at start.
func (r *Repository) All(ctx context.Context) ([]rule.Rule, error) {
	return r.query(ctx, selectSQL+` ORDER BY id`)
}

// Get returns one rule of a user or rule.ErrNotFound.
func (r *Repository) Get(ctx context.Context, userID string, id int64) (*rule.Rule, error) {
	rules, err := r.query(ctx, selectSQL+` WHERE user_id = $1 AND id = $2`, userID, id)
	if err != nil {
		return nil, err
	}
	if len(rules) == 0 {
		return nil, rule.ErrNotFound
	}

	return &rules[0], nil
}

// Delete removes a rule of a user or returns rule.ErrNotFound; its states go by ON DELETE CASCADE.
func (r *Repository) Delete(ctx context.Context, userID string, id int64) error {
	tag, err := r.pool.Exec(ctx, `DELETE FROM rules WHERE user_id = $1 AND id = $2`, userID, id)
	if err != nil {
		return fmt.Errorf("delete rule %d: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return rule.ErrNotFound
	}

	return nil
}

// Count returns how many rules a user has.
func (r *Repository) Count(ctx context.Context, userID string) (int, error) {
	var n int
	if err := r.pool.QueryRow(ctx, `SELECT count(*) FROM rules WHERE user_id = $1`, userID).Scan(&n); err != nil {
		return 0, fmt.Errorf("count rules: %w", err)
	}

	return n, nil
}

// query skips a stored condition that no longer parses, so one bad row does not stop the engines.
func (r *Repository) query(ctx context.Context, sql string, args ...any) ([]rule.Rule, error) {
	rows, err := r.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("select rules: %w", err)
	}
	defer rows.Close()

	rules := []rule.Rule{}
	for rows.Next() {
		var (
			rl  rule.Rule
			raw []byte
		)
		if err := rows.Scan(&rl.ID, &rl.UserID, &rl.Name, &rl.Symbols, &raw); err != nil {
			return nil, fmt.Errorf("scan rule: %w", err)
		}
		cond, err := condition.Parse(raw)
		if err != nil {
			r.logger.WarnContext(ctx, "stored rule skipped", "rule_id", rl.ID, "error", err)
			continue
		}
		rl.Condition = cond
		rules = append(rules, rl)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read rules: %w", err)
	}

	return rules, nil
}
