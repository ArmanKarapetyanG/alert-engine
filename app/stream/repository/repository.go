// Package repository holds the SQL of the stream domain: rule states, the last
// tick of each symbol, closed candles and the newest news item of each symbol.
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

const insertCandlesSQL = `
	INSERT INTO candles (symbol, interval, time, close)
	SELECT * FROM unnest($1::text[], $2::text[], $3::timestamptz[], $4::double precision[])
	ON CONFLICT (symbol, interval, time) DO NOTHING`

const upsertNewsStatesSQL = `
	INSERT INTO news_states (symbol, last_id, last_time)
	SELECT * FROM unnest($1::text[], $2::text[], $3::timestamptz[])
	ON CONFLICT (symbol) DO UPDATE SET last_id = EXCLUDED.last_id, last_time = EXCLUDED.last_time`

const forgetTicksSQL = `DELETE FROM symbol_states WHERE symbol = ANY($1)`

const forgetNewsSQL = `DELETE FROM news_states WHERE symbol = ANY($1)`

const forgetCandlesSQL = `
	DELETE FROM candles c
	USING unnest($1::text[], $2::text[]) AS f(symbol, interval)
	WHERE c.symbol = f.symbol AND c.interval = f.interval`

// keepCandles is how many of the latest closed candles of a series are loaded
// and kept: more than the longest indicator warm-up needs.
const keepCandles = 500

// latestCandlesSQL numbers the candles of each series from the newest; $1 is keepCandles.
const latestCandlesSQL = `
	SELECT symbol, interval, time, close FROM (
		SELECT symbol, interval, time, close,
			row_number() OVER (PARTITION BY symbol, interval ORDER BY time DESC) AS n
		FROM candles) c
	WHERE n <= $1
	ORDER BY symbol, interval, time`

const pruneCandlesSQL = `
	DELETE FROM candles c
	USING (SELECT symbol, interval, time FROM (
		SELECT symbol, interval, time,
			row_number() OVER (PARTITION BY symbol, interval ORDER BY time DESC) AS n
		FROM candles) numbered WHERE n > $1) old
	WHERE c.symbol = old.symbol AND c.interval = old.interval AND c.time = old.time`

// The symbols of every rule are one hashed set: a single pass over candles, not a lookup per row.
const pruneUnlistedCandlesSQL = `DELETE FROM candles WHERE symbol NOT IN (SELECT DISTINCT unnest(symbols) FROM rules)`

const pruneUnlistedNewsSQL = `DELETE FROM news_states WHERE symbol NOT IN (SELECT DISTINCT unnest(symbols) FROM rules)`

// Repository stores the stream state in PostgreSQL.
type Repository struct {
	pool *pgxpool.Pool
}

// New returns a repository on the pool.
func New(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

// Save stores a commit in one transaction: alerts and every state they came from together or not at all.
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

		if len(c.Forgotten.Ticks) > 0 {
			if _, err := tx.Exec(ctx, forgetTicksSQL, c.Forgotten.Ticks); err != nil {
				return fmt.Errorf("forget symbol states: %w", err)
			}
		}
		if len(c.Forgotten.News) > 0 {
			if _, err := tx.Exec(ctx, forgetNewsSQL, c.Forgotten.News); err != nil {
				return fmt.Errorf("forget news states: %w", err)
			}
		}
		if len(c.Forgotten.Series) > 0 {
			symbols := make([]string, len(c.Forgotten.Series))
			intervals := make([]string, len(c.Forgotten.Series))
			for i, k := range c.Forgotten.Series {
				symbols[i], intervals[i] = k.Symbol, k.Interval
			}
			if _, err := tx.Exec(ctx, forgetCandlesSQL, symbols, intervals); err != nil {
				return fmt.Errorf("forget candles: %w", err)
			}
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

		if len(c.Candles) > 0 {
			symbols := make([]string, len(c.Candles))
			intervals := make([]string, len(c.Candles))
			times := make([]time.Time, len(c.Candles))
			closes := make([]float64, len(c.Candles))
			for i, k := range c.Candles {
				symbols[i], intervals[i], times[i], closes[i] = k.Symbol, k.Interval, k.Time, k.Close
			}
			if _, err := tx.Exec(ctx, insertCandlesSQL, symbols, intervals, times, closes); err != nil {
				return fmt.Errorf("insert candles: %w", err)
			}
		}

		if len(c.News) > 0 {
			symbols := make([]string, len(c.News))
			ids := make([]string, len(c.News))
			times := make([]time.Time, len(c.News))
			for i, n := range c.News {
				symbols[i], ids[i], times[i] = n.Symbol, n.LastID, n.LastTime
			}
			if _, err := tx.Exec(ctx, upsertNewsStatesSQL, symbols, ids, times); err != nil {
				return fmt.Errorf("upsert news states: %w", err)
			}
		}

		return nil
	})
}

// Load reads every rule state, symbol state and news state, and the latest keepCandles candles of every series.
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

	rows, err = r.pool.Query(ctx, latestCandlesSQL, keepCandles)
	if err != nil {
		return state, fmt.Errorf("query candles: %w", err)
	}
	state.Candles, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (stream.Candle, error) {
		var c stream.Candle
		err := row.Scan(&c.Symbol, &c.Interval, &c.Time, &c.Close)
		c.Time = c.Time.UTC()
		return c, err
	})
	if err != nil {
		return state, fmt.Errorf("read candles: %w", err)
	}

	rows, err = r.pool.Query(ctx, `SELECT symbol, last_id, last_time FROM news_states`)
	if err != nil {
		return state, fmt.Errorf("query news states: %w", err)
	}
	state.News, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (stream.NewsState, error) {
		var n stream.NewsState
		err := row.Scan(&n.Symbol, &n.LastID, &n.LastTime)
		n.LastTime = n.LastTime.UTC()
		return n, err
	})
	if err != nil {
		return state, fmt.Errorf("read news states: %w", err)
	}

	return state, nil
}

// Prune keeps the latest keepCandles candles of every series and drops the
// candles and news states of symbols that no rule lists any more.
func (r *Repository) Prune(ctx context.Context) error {
	if _, err := r.pool.Exec(ctx, pruneCandlesSQL, keepCandles); err != nil {
		return fmt.Errorf("prune old candles: %w", err)
	}
	if _, err := r.pool.Exec(ctx, pruneUnlistedCandlesSQL); err != nil {
		return fmt.Errorf("prune candles of unlisted symbols: %w", err)
	}
	if _, err := r.pool.Exec(ctx, pruneUnlistedNewsSQL); err != nil {
		return fmt.Errorf("prune news states of unlisted symbols: %w", err)
	}

	return nil
}
