// Package app assembles alertd's components in start order.
package app

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ArmanKarapetyanG/alert-engine/internal/adapters/postgres"
	"github.com/ArmanKarapetyanG/alert-engine/internal/buildinfo"
	"github.com/ArmanKarapetyanG/alert-engine/internal/config"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/diag"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/httpx"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/lifecycle"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/pgpool"
	"github.com/ArmanKarapetyanG/alert-engine/migrations"
	"github.com/ArmanKarapetyanG/alert-engine/web"
)

const (
	postgresName          = "postgres"
	postgresRetryInterval = 500 * time.Millisecond
)

// New returns the components in start order.
func New(cfg *config.AppConfig, logger *slog.Logger, diagnostics *diag.Server) ([]lifecycle.Component, error) {
	pool, err := pgpool.New(cfg.Postgres)
	if err != nil {
		return nil, fmt.Errorf("create postgres pool: %w", err)
	}
	diagnostics.RegisterReady(postgresName, pool.Ping)

	engine := httpx.New(logger.With("component", "http"))
	httpx.Health(engine, buildinfo.Version, cfg.Runtime.HealthCheckTimeout,
		map[string]func(context.Context) error{postgresName: pool.Ping})
	httpx.OpenAPI(engine)
	httpx.Static(engine, web.Files)

	domains, err := wireDomains(cfg, logger, pool, engine)
	if err != nil {
		return nil, err
	}

	components := []lifecycle.Component{postgresComponent(pool, logger.With("component", postgresName))}
	components = append(components, domains...)

	return append(components, HTTPComponent("http", newHTTPServer(cfg.HTTP, engine), cfg.HTTP.ShutdownTimeout)), nil
}

func postgresComponent(pool *pgxpool.Pool, logger *slog.Logger) lifecycle.Component {
	return lifecycle.Component{
		Name: postgresName,
		Start: func(ctx context.Context) error {
			if err := waitReachable(ctx, pool); err != nil {
				return err
			}

			applied, err := postgres.Migrate(ctx, pool, migrations.Files)
			if err != nil {
				return fmt.Errorf("migrate: %w", err)
			}
			logger.Info("schema is up to date", "applied", applied)

			return nil
		},
		Stop: func(context.Context) error {
			pool.Close()
			return nil
		},
	}
}

// After a host reboot both containers start together and the first connections are refused.
func waitReachable(ctx context.Context, pool *pgxpool.Pool) error {
	for {
		err := pool.Ping(ctx)
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("postgres is unreachable: %w", err)
		case <-time.After(postgresRetryInterval):
		}
	}
}
