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

// Migrate applies the migrations from files that have not run yet and returns
// their names. Everything runs in one transaction under an advisory lock: two
// instances starting together cannot apply a file twice, and a failing file
// leaves nothing half-applied.
func Migrate(ctx context.Context, pool *pgxpool.Pool, files fs.FS) ([]string, error) {
	entries, err := fs.ReadDir(files, ".")
	if err != nil {
		return nil, fmt.Errorf("read migrations: %w", err)
	}
	var applied []string
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		applied = applied[:0]
		const lock = `SELECT pg_advisory_xact_lock(hashtextextended('alert-engine/schema', 0))`
		if _, err := tx.Exec(ctx, lock); err != nil {
			return fmt.Errorf("lock schema: %w", err)
		}
		const versions = `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			filename   TEXT PRIMARY KEY,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)`
		if _, err := tx.Exec(ctx, versions); err != nil {
			return fmt.Errorf("create schema_migrations: %w", err)
		}
		for _, entry := range entries {
			name := entry.Name()
			if entry.IsDir() || !strings.HasSuffix(name, ".sql") {
				continue
			}
			const mark = `INSERT INTO schema_migrations (filename) VALUES ($1) ON CONFLICT DO NOTHING`
			tag, err := tx.Exec(ctx, mark, name)
			if err != nil {
				return fmt.Errorf("record %s: %w", name, err)
			}
			if tag.RowsAffected() == 0 {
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
