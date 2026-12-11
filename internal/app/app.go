// Package app assembles alertd's components in start order. The lifecycle
// stops them in reverse: the HTTP server goes first, the database pool last.
package app

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ArmanKarapetyanG/alert-engine/internal/adapters/postgres"
	"github.com/ArmanKarapetyanG/alert-engine/internal/api/rest"
	"github.com/ArmanKarapetyanG/alert-engine/internal/buildinfo"
	"github.com/ArmanKarapetyanG/alert-engine/internal/config"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/diag"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/lifecycle"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/logx"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/pgpool"
	"github.com/ArmanKarapetyanG/alert-engine/migrations"
	"github.com/ArmanKarapetyanG/alert-engine/web"
)

// New returns the components in start order.
func New(logger *logx.Logger, cfg *config.AppConfig, diagnostics *diag.Server) ([]lifecycle.Component, error) {
	pool, err := pgpool.New(cfg.Postgres)
	if err != nil {
		return nil, fmt.Errorf("create postgres pool: %w", err)
	}
	diagnostics.RegisterReady("postgres", pool.Ping)

	api := rest.New(rest.Config{
		Version:            buildinfo.Version,
		HealthTimeout:      cfg.Runtime.HealthCheckTimeout,
		StreamWriteTimeout: cfg.HTTP.StreamWriteTimeout,
		MaxStreams:         cfg.HTTP.MaxStreams,
	}, logger.Named("http"), web.Files, map[string]rest.Check{"postgres": pool.Ping})
	server := newHTTPServer(cfg.HTTP, api.Handler())
	server.RegisterOnShutdown(api.CloseStreams)

	return []lifecycle.Component{
		postgresComponent(pool, logger.Named("postgres")),
		HTTPComponent("http", server, cfg.HTTP.ShutdownTimeout),
	}, nil
}

// postgresComponent waits for the database, applies migrations, and closes
// the pool after every component that uses it has stopped.
func postgresComponent(pool *pgxpool.Pool, logger *logx.Logger) lifecycle.Component {
	return lifecycle.Component{
		Name: "postgres",
		Start: func(ctx context.Context) error {
			if err := waitReachable(ctx, pool); err != nil {
				return err
			}
			applied, err := postgres.Migrate(ctx, pool, migrations.Files)
			if err != nil {
				return fmt.Errorf("migrate: %w", err)
			}
			logger.Info("schema is up to date", logx.Strings("applied", applied))

			return nil
		},
		Stop: func(context.Context) error {
			pool.Close()
			return nil
		},
	}
}

// waitReachable pings until PostgreSQL answers: after a host reboot both
// containers start together and the first connections are refused.
func waitReachable(ctx context.Context, pool *pgxpool.Pool) error {
	const retry = 500 * time.Millisecond
	for {
		err := pool.Ping(ctx)
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("postgres is unreachable: %w", err)
		case <-time.After(retry):
		}
	}
}
