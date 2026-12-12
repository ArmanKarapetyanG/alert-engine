package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ArmanKarapetyanG/alert-engine/app/rule"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule/condition"
	"github.com/ArmanKarapetyanG/alert-engine/internal/adapters/postgres"
	"github.com/ArmanKarapetyanG/alert-engine/migrations"
)

func TestRepositoryIntegration(t *testing.T) {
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
	repo := New(pool, slog.New(slog.DiscardHandler))
	user := fmt.Sprintf("rule-repo-%d", time.Now().UnixNano())
	cond, err := condition.Parse([]byte(`{"left": {"price": {}}, "op": "gt", "right": {"value": 1.085}}`))
	if err != nil {
		t.Fatal(err)
	}

	created := &rule.Rule{UserID: user, Name: "n", Symbols: []string{"EUR/USD", "EVAL:A"}, Condition: cond}
	if err := repo.Create(ctx, created); err != nil || created.ID == 0 {
		t.Fatalf("Create() id = %d, error = %v", created.ID, err)
	}

	listed, err := repo.List(ctx, user)
	if err != nil || len(listed) != 1 || listed[0].ID != created.ID || listed[0].Name != "n" || len(listed[0].Symbols) != 2 {
		t.Fatalf("List() = %+v, %v; want the created rule", listed, err)
	}
	// JSONB reorders keys: compare the decoded values.
	stored, _ := listed[0].Condition.MarshalJSON()
	var got, want any
	_ = json.Unmarshal(stored, &got)
	_ = json.Unmarshal([]byte(`{"left":{"price":{}},"op":"gt","right":{"value":1.085}}`), &want)
	if !reflect.DeepEqual(got, want) {
		t.Errorf("stored condition = %s", stored)
	}

	if got, err := repo.Get(ctx, user, created.ID); err != nil || got.ID != created.ID {
		t.Errorf("Get() = %+v, %v", got, err)
	}
	if _, err := repo.Get(ctx, user+"-other", created.ID); !errors.Is(err, rule.ErrNotFound) {
		t.Errorf("Get() by another user error = %v, want ErrNotFound", err)
	}
	if other, err := repo.List(ctx, user+"-other"); err != nil || len(other) != 0 {
		t.Errorf("List() of another user = %+v, %v; want none", other, err)
	}
	if err := repo.Delete(ctx, user+"-other", created.ID); !errors.Is(err, rule.ErrNotFound) {
		t.Errorf("Delete() by another user error = %v, want ErrNotFound", err)
	}
	if n, err := repo.Count(ctx, user); err != nil || n != 1 {
		t.Errorf("Count() = %d, %v; want 1", n, err)
	}

	if err := repo.Delete(ctx, user, created.ID); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}
	if err := repo.Delete(ctx, user, created.ID); !errors.Is(err, rule.ErrNotFound) {
		t.Errorf("second Delete() error = %v, want ErrNotFound", err)
	}
	if left, err := repo.List(ctx, user); err != nil || len(left) != 0 {
		t.Errorf("List() after delete = %+v, %v; want none", left, err)
	}
}
