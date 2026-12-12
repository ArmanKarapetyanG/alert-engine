// Package repository holds the SQL of the alerts domain.
package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ArmanKarapetyanG/alert-engine/app/alert"
)

// A firing that is already stored is skipped: (rule_id, symbol, firing) is unique.
const insertSQL = `
	INSERT INTO alerts (user_id, rule_id, symbol, firing, triggered_at, detected_at, observed)
	SELECT * FROM unnest($1::text[], $2::bigint[], $3::text[], $4::bigint[], $5::timestamptz[], $6::timestamptz[], $7::jsonb[])
	ON CONFLICT (rule_id, symbol, firing) DO NOTHING`

// Insert stores alerts inside the caller's transaction, so that they commit
// together with the rule state that produced them.
func Insert(ctx context.Context, tx pgx.Tx, alerts []alert.Alert) error {
	if len(alerts) == 0 {
		return nil
	}

	users := make([]string, len(alerts))
	rules := make([]int64, len(alerts))
	symbols := make([]string, len(alerts))
	firings := make([]int64, len(alerts))
	triggered := make([]time.Time, len(alerts))
	detected := make([]time.Time, len(alerts))
	observed := make([]string, len(alerts))
	for i, a := range alerts {
		values, err := json.Marshal(a.Values)
		if err != nil {
			return fmt.Errorf("encode values of rule %d on %s: %w", a.RuleID, a.Symbol, err)
		}
		users[i], rules[i], symbols[i], firings[i] = a.UserID, a.RuleID, a.Symbol, a.Firing
		triggered[i], detected[i], observed[i] = a.TriggeredAt, a.DetectedAt, string(values)
	}

	if _, err := tx.Exec(ctx, insertSQL, users, rules, symbols, firings, triggered, detected, observed); err != nil {
		return fmt.Errorf("insert alerts: %w", err)
	}

	return nil
}
