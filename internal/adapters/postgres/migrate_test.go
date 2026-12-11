package postgres_test

import (
	"context"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ArmanKarapetyanG/alert-engine/internal/adapters/postgres"
	"github.com/ArmanKarapetyanG/alert-engine/migrations"
)

// TestMigrateIntegration needs a PostgreSQL superuser URL, for example the
// local stack: TEST_POSTGRES_URL=postgres://alerts:alerts@localhost:55435/alerts?sslmode=disable
// (task test:integration). It works in a throwaway database.
func TestMigrateIntegration(t *testing.T) {
	url := os.Getenv("TEST_POSTGRES_URL")
	if url == "" {
		t.Skip("TEST_POSTGRES_URL is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pool := throwawayDatabase(ctx, t, url)
	first, err := postgres.Migrate(ctx, pool, migrations.Files)
	if err != nil {
		t.Fatalf("first run: %v", err)
	}
	if !slices.Contains(first, "001_init.sql") {
		t.Fatalf("first run applied %v, want 001_init.sql among them", first)
	}
	second, err := postgres.Migrate(ctx, pool, migrations.Files)
	if err != nil {
		t.Fatalf("second run: %v", err)
	}
	if len(second) != 0 {
		t.Fatalf("second run applied %v, want nothing", second)
	}
}

func throwawayDatabase(ctx context.Context, t *testing.T, url string) *pgxpool.Pool {
	t.Helper()
	admin, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	name := fmt.Sprintf("migrate_test_%d", time.Now().UnixNano())
	if _, err = admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatalf("create database: %v", err)
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}
	cfg.ConnConfig.Database = name
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("open pool: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer dropCancel()
		if _, dropErr := admin.Exec(dropCtx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)"); dropErr != nil {
			t.Errorf("drop database: %v", dropErr)
		}
		_ = admin.Close(dropCtx)
	})

	return pool
}
