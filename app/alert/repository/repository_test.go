package repository

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ArmanKarapetyanG/alert-engine/app/alert"
	"github.com/ArmanKarapetyanG/alert-engine/internal/adapters/postgres"
	"github.com/ArmanKarapetyanG/alert-engine/migrations"
)

func TestListIntegration(t *testing.T) {
	url := os.Getenv("TEST_POSTGRES_URL")
	if url == "" {
		t.Skip("TEST_POSTGRES_URL is unset")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := postgres.Migrate(ctx, pool, migrations.Files); err != nil {
		t.Fatal(err)
	}
	user := fmt.Sprintf("alert-repo-%d", time.Now().UnixNano())
	ruleID := -time.Now().UnixNano() // alerts.rule_id is not a foreign key: a unique negative id never meets a real rule
	base := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)
	at := func(ms int) time.Time { return base.Add(time.Duration(ms) * time.Millisecond) }
	// Inserted out of order; firing 1 is inserted twice, as a retry would.
	alerts := []alert.Alert{
		{UserID: user, RuleID: ruleID, Symbol: "EVAL:A", Firing: 2, TriggeredAt: at(200), DetectedAt: at(2000), Values: map[string]float64{"price": 2}},
		{UserID: user, RuleID: ruleID, Symbol: "EVAL:A", Firing: 1, TriggeredAt: at(100), DetectedAt: at(1000), Values: map[string]float64{"price": 1}},
		{UserID: user, RuleID: ruleID, Symbol: "EVAL:A", Firing: 1, TriggeredAt: at(100), DetectedAt: at(1500), Values: map[string]float64{"price": 9}},
		{UserID: user, RuleID: ruleID, Symbol: "EVAL:A", Firing: 3, TriggeredAt: at(300), DetectedAt: at(3000)},
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := Insert(ctx, tx, alerts); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	repo := New(pool)

	tests := []struct {
		name    string
		since   time.Time
		limit   int
		firings []int64
	}{
		{"all, oldest first, retry kept once", time.Time{}, 10, []int64{1, 2, 3}},
		{"since is inclusive", at(2000), 10, []int64{2, 3}},
		{"since after the last", at(3001), 10, nil},
		{"limit keeps the oldest", time.Time{}, 2, []int64{1, 2}},
	}
	for _, tt := range tests {
		got, err := repo.List(ctx, user, tt.since, tt.limit)
		if err != nil {
			t.Fatalf("%s: List() error = %v", tt.name, err)
		}
		firings := make([]int64, 0, len(got))
		for _, a := range got {
			firings = append(firings, a.Firing)
		}
		if fmt.Sprint(firings) != fmt.Sprint(tt.firings) {
			t.Errorf("%s: firings = %v, want %v", tt.name, firings, tt.firings)
		}
		if len(got) > 0 && got[0].Firing == 1 && got[0].Values["price"] != 1 {
			t.Errorf("%s: firing 1 values = %v, want the first insert", tt.name, got[0].Values)
		}
	}
}
