package repository

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ArmanKarapetyanG/alert-engine/app/alert"
	"github.com/ArmanKarapetyanG/alert-engine/app/stream"
	"github.com/ArmanKarapetyanG/alert-engine/internal/adapters/postgres"
	"github.com/ArmanKarapetyanG/alert-engine/migrations"
)

func TestSaveIntegration(t *testing.T) {
	url := os.Getenv("TEST_POSTGRES_URL")
	if url == "" {
		t.Skip("TEST_POSTGRES_URL is unset")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := postgres.Migrate(ctx, pool, migrations.Files); err != nil {
		t.Fatal(err)
	}

	run := time.Now().UnixNano()
	user, symbol := fmt.Sprintf("stream-it-%d", run), fmt.Sprintf("EVAL:IT%d", run)
	var kept, deleted int64
	for _, id := range []*int64{&kept, &deleted} {
		err := pool.QueryRow(ctx, `INSERT INTO rules (user_id, name, symbols, condition) VALUES ($1, 'it', $2, '{}') RETURNING id`,
			user, []string{symbol}).Scan(id)
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, `DELETE FROM rules WHERE id = $1`, deleted); err != nil {
		t.Fatal(err)
	}

	at := time.Date(2026, 12, 12, 15, 0, 0, 480_000_000, time.UTC)
	commit := stream.Commit{
		Alerts: []alert.Alert{{UserID: user, RuleID: kept, Symbol: symbol, Firing: 1, TriggeredAt: at, DetectedAt: at, Values: map[string]float64{"price": 1.0852}}},
		Rules: []stream.RuleState{
			{RuleID: kept, Symbol: symbol, Active: true, Firing: 1},
			{RuleID: deleted, Symbol: symbol, Active: true, Firing: 1},
		},
		Symbols: []stream.SymbolState{{Symbol: symbol, LastTime: at, LastPrice: 1.0852}},
	}
	repo := New(pool)
	for i := range 2 {
		if err := repo.Save(ctx, commit); err != nil {
			t.Fatalf("save %d: %v", i+1, err)
		}
	}

	counts := []struct {
		query string
		want  int
	}{
		{`SELECT count(*) FROM alerts WHERE user_id = $1`, 1},
		{`SELECT count(*) FROM rule_states WHERE symbol = $1 AND rule_id = ANY($2)`, 1},
		{`SELECT count(*) FROM symbol_states WHERE symbol = $1 AND last_time = $2`, 1},
	}
	args := [][]any{{user}, {symbol, []int64{kept, deleted}}, {symbol, at}}
	for i, c := range counts {
		var got int
		if err := pool.QueryRow(ctx, c.query, args[i]...).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != c.want {
			t.Fatalf("%s: %d rows, want %d", c.query, got, c.want)
		}
	}

	state, err := repo.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, s := range state.Symbols {
		found = found || (s.Symbol == symbol && s.LastTime.Equal(at) && s.LastPrice == 1.0852)
	}
	if !found {
		t.Fatalf("Load did not return the symbol state of %s", symbol)
	}
}
