// Package repository holds the SQL of the stream domain: rule states and the last tick of each symbol.
package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	alertrepo "github.com/ArmanKarapetyanG/alert-engine/app/alert/repository"
	"github.com/ArmanKarapetyanG/alert-engine/app/stream"
)

// The join skips states of rules deleted since the engine saw them.
const upsertRuleStatesSQL = `
	INSERT INTO rule_states (rule_id, symbol, active, firing)
	SELECT s.rule_id, s.symbol, s.active, s.firing
	FROM unnest($1::bigint[], $2::text[], $3::boolean[], $4::bigint[]) AS s(rule_id, symbol, active, firing)
	JOIN rules r ON r.id = s.rule_id
	ON CONFLICT (rule_id, symbol) DO UPDATE SET active = EXCLUDED.active, firing = EXCLUDED.firing`

const upsertSymbolStatesSQL = `
	INSERT INTO symbol_states (symbol, last_time, last_price)
	SELECT * FROM unnest($1::text[], $2::timestamptz[], $3::double precision[])
	ON CONFLICT (symbol) DO UPDATE SET last_time = EXCLUDED.last_time, last_price = EXCLUDED.last_price`

// Repository stores the stream state in PostgreSQL.
type Repository struct {
	pool *pgxpool.Pool
}

// New returns a repository on the pool.
func New(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

// Save stores a commit in one transaction: alerts, rule states and symbol states together or not at all.
func (r *Repository) Save(ctx context.Context, c stream.Commit) error {
	err := r.save(ctx, c)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23503" {
		// A rule was deleted between the join and the insert: the join skips it on the second run.
		err = r.save(ctx, c)
	}

	return err
}

func (r *Repository) save(ctx context.Context, c stream.Commit) error {
	return pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		if err := alertrepo.Insert(ctx, tx, c.Alerts); err != nil {
			return err
		}

		if len(c.Rules) > 0 {
			ids := make([]int64, len(c.Rules))
			symbols := make([]string, len(c.Rules))
			active := make([]bool, len(c.Rules))
			firing := make([]int64, len(c.Rules))
			for i, s := range c.Rules {
				ids[i], symbols[i], active[i], firing[i] = s.RuleID, s.Symbol, s.Active, s.Firing
			}
			if _, err := tx.Exec(ctx, upsertRuleStatesSQL, ids, symbols, active, firing); err != nil {
				return fmt.Errorf("upsert rule states: %w", err)
			}
		}

		if len(c.Symbols) > 0 {
			symbols := make([]string, len(c.Symbols))
			times := make([]time.Time, len(c.Symbols))
			prices := make([]float64, len(c.Symbols))
			for i, s := range c.Symbols {
				symbols[i], times[i], prices[i] = s.Symbol, s.LastTime, s.LastPrice
			}
			if _, err := tx.Exec(ctx, upsertSymbolStatesSQL, symbols, times, prices); err != nil {
				return fmt.Errorf("upsert symbol states: %w", err)
			}
		}

		return nil
	})
}

// Load reads every rule state and symbol state.
func (r *Repository) Load(ctx context.Context) (stream.State, error) {
	var state stream.State

	rows, err := r.pool.Query(ctx, `SELECT rule_id, symbol, active, firing FROM rule_states`)
	if err != nil {
		return state, fmt.Errorf("query rule states: %w", err)
	}
	state.Rules, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (stream.RuleState, error) {
		var s stream.RuleState
		err := row.Scan(&s.RuleID, &s.Symbol, &s.Active, &s.Firing)
		return s, err
	})
	if err != nil {
		return state, fmt.Errorf("read rule states: %w", err)
	}

	rows, err = r.pool.Query(ctx, `SELECT symbol, last_time, last_price FROM symbol_states`)
	if err != nil {
		return state, fmt.Errorf("query symbol states: %w", err)
	}
	state.Symbols, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (stream.SymbolState, error) {
		var s stream.SymbolState
		err := row.Scan(&s.Symbol, &s.LastTime, &s.LastPrice)
		s.LastTime = s.LastTime.UTC()
		return s, err
	})
	if err != nil {
		return state, fmt.Errorf("read symbol states: %w", err)
	}

	return state, nil
}
