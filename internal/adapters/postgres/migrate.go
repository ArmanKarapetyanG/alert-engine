// Package postgres holds all SQL of the service.
package postgres

import (
	"context"
	"fmt"
	"io/fs"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	lockSchemaSQL = `SELECT pg_advisory_xact_lock(hashtextextended('alert-engine/schema', 0))`

	createVersionTableSQL = `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			filename   TEXT PRIMARY KEY,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)`

	// recordVersionSQL affects no row when the file has been applied before.
	recordVersionSQL = `INSERT INTO schema_migrations (filename) VALUES ($1) ON CONFLICT DO NOTHING`
)

// Migrate applies the migrations from files that have not run yet and returns
// their names. It runs in one transaction under an advisory lock.
func Migrate(ctx context.Context, pool *pgxpool.Pool, files fs.FS) ([]string, error) {
	// File-name order is the order the migrations apply in.
	entries, err := fs.ReadDir(files, ".")
	if err != nil {
		return nil, fmt.Errorf("read migrations: %w", err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		names = append(names, entry.Name())
	}

	var applied []string
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, lockSchemaSQL); err != nil {
			return fmt.Errorf("lock schema: %w", err)
		}
		if _, err := tx.Exec(ctx, createVersionTableSQL); err != nil {
			return fmt.Errorf("create schema_migrations: %w", err)
		}

		for _, name := range names {
			inserted, err := tx.Exec(ctx, recordVersionSQL, name)
			if err != nil {
				return fmt.Errorf("record %s: %w", name, err)
			}
			if inserted.RowsAffected() == 0 {
				continue
			}

			script, err := fs.ReadFile(files, name)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, string(script)); err != nil {
				return fmt.Errorf("apply %s: %w", name, err)
			}
			applied = append(applied, name)
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	return applied, nil
}
