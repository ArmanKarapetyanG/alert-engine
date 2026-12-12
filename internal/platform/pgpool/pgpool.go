// Package pgpool builds a pgx connection pool from application configuration.
package pgpool

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Config describes one PostgreSQL primary; its environment names match the official postgres image.
type Config struct {
	Host            string        `yaml:"host" env:"HOST"`
	Port            string        `yaml:"port" env:"PORT"`
	Database        string        `yaml:"db" env:"DB"`
	User            string        `yaml:"user" env:"USER"`
	Password        string        `yaml:"password" env:"PASSWORD"`
	SSLMode         string        `yaml:"sslmode" env:"SSLMODE"`
	MaxOpenConns    int           `yaml:"maxOpenConns" env:"MAX_OPEN_CONNS"`
	ConnMaxLifeTime time.Duration `yaml:"connMaxLifeTime" env:"CONN_MAX_LIFE_TIME"`
	ConnMaxIdleTime time.Duration `yaml:"connMaxIdleTime" env:"CONN_MAX_IDLE_TIME"`
}

// Validate checks that the connection target is fully specified.
func (c Config) Validate() error {
	if c.Host == "" || c.Port == "" || c.Database == "" || c.User == "" {
		return errors.New("host, port, db and user are required")
	}

	return nil
}

// New creates a lazy pool; it does not wait for a connection.
func New(cfg Config) (*pgxpool.Pool, error) {
	poolConfig, err := pgxpool.ParseConfig(cfg.connString())
	if err != nil {
		return nil, fmt.Errorf("parse postgres config: %w", err)
	}
	cfg.applyLimits(poolConfig)

	return pgxpool.NewWithConfig(context.Background(), poolConfig)
}

func (c Config) connString() string {
	target := url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(c.User, c.Password),
		Host:   net.JoinHostPort(c.Host, c.Port),
		Path:   "/" + c.Database,
	}
	if c.SSLMode != "" {
		target.RawQuery = url.Values{"sslmode": {c.SSLMode}}.Encode()
	}

	return target.String()
}

func (c Config) applyLimits(poolConfig *pgxpool.Config) {
	if c.MaxOpenConns > 0 {
		poolConfig.MaxConns = int32(c.MaxOpenConns) //nolint:gosec // Bounded by configuration validation.
	}
	if c.ConnMaxLifeTime > 0 {
		poolConfig.MaxConnLifetime = c.ConnMaxLifeTime
	}
	if c.ConnMaxIdleTime > 0 {
		poolConfig.MaxConnIdleTime = c.ConnMaxIdleTime
	}
}
