package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ArmanKarapetyanG/alert-engine/app/alert"
)

// Repository reads alerts from PostgreSQL.
type Repository struct {
	pool *pgxpool.Pool
}

// New returns a repository on pool.
func New(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

// List returns at most limit alerts of a user detected at or after since, oldest
// first. A zero since means no lower bound.
func (r *Repository) List(ctx context.Context, userID string, since time.Time, limit int) ([]alert.Alert, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT id, user_id, rule_id, symbol, firing, triggered_at, detected_at, observed
		FROM alerts
		WHERE user_id = $1 AND ($2::timestamptz IS NULL OR detected_at >= $2)
		ORDER BY detected_at, id
		LIMIT $3`, userID, lowerBound(since), limit)
	if err != nil {
		return nil, fmt.Errorf("select alerts: %w", err)
	}
	defer rows.Close()

	alerts := []alert.Alert{}
	for rows.Next() {
		var a alert.Alert
		if err := rows.Scan(&a.ID, &a.UserID, &a.RuleID, &a.Symbol, &a.Firing, &a.TriggeredAt, &a.DetectedAt, &a.Values); err != nil {
			return nil, fmt.Errorf("scan alert: %w", err)
		}
		alerts = append(alerts, a)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read alerts: %w", err)
	}

	return alerts, nil
}

func lowerBound(since time.Time) *time.Time {
	if since.IsZero() {
		return nil
	}

	return &since
}
