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
	names, err := scriptNames(files)
	if err != nil {
		return nil, fmt.Errorf("read migrations: %w", err)
	}
	var applied []string
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if err := prepareVersionTable(ctx, tx); err != nil {
			return err
		}
		var err error
		applied, err = applyPending(ctx, tx, files, names)

		return err
	})
	if err != nil {
		return nil, err
	}

	return applied, nil
}

// scriptNames lists the migrations in file-name order, the order they apply in.
func scriptNames(files fs.FS) ([]string, error) {
	entries, err := fs.ReadDir(files, ".")
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		names = append(names, entry.Name())
	}

	return names, nil
}

func prepareVersionTable(ctx context.Context, tx pgx.Tx) error {
	if _, err := tx.Exec(ctx, lockSchemaSQL); err != nil {
		return fmt.Errorf("lock schema: %w", err)
	}
	if _, err := tx.Exec(ctx, createVersionTableSQL); err != nil {
		return fmt.Errorf("create schema_migrations: %w", err)
	}

	return nil
}

func applyPending(ctx context.Context, tx pgx.Tx, files fs.FS, names []string) ([]string, error) {
	var applied []string
	for _, name := range names {
		inserted, err := tx.Exec(ctx, recordVersionSQL, name)
		if err != nil {
			return nil, fmt.Errorf("record %s: %w", name, err)
		}
		if inserted.RowsAffected() == 0 {
			continue
		}
		script, err := fs.ReadFile(files, name)
		if err != nil {
			return nil, err
		}
		if _, err := tx.Exec(ctx, string(script)); err != nil {
			return nil, fmt.Errorf("apply %s: %w", name, err)
		}
		applied = append(applied, name)
	}

	return applied, nil
}
