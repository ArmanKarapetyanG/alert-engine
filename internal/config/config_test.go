package config_test

import (
	"path/filepath"
	"runtime"
	"testing"

	"github.com/ArmanKarapetyanG/alert-engine/internal/config"
)

// The production env file is shared by alertd and the postgres image, so the
// variable names must be the image's own: POSTGRES_USER, POSTGRES_PASSWORD,
// POSTGRES_DB.
func TestEnvironmentOverridesUseThePostgresImageNames(t *testing.T) {
	_, file, _, _ := runtime.Caller(0)
	t.Setenv("CONFIG_PATH", filepath.Join(filepath.Dir(file), "..", "..", "config", "local.yaml"))
	t.Setenv("POSTGRES_HOST", "postgres")
	t.Setenv("POSTGRES_PORT", "5432")
	t.Setenv("POSTGRES_DB", "prod_db")
	t.Setenv("POSTGRES_USER", "prod_user")
	t.Setenv("POSTGRES_PASSWORD", "secret")
	t.Setenv("HTTP_ADDRESS", ":9999")

	cfg, err := config.New()
	if err != nil {
		t.Fatal(err)
	}
	pg := cfg.Postgres
	if pg.Host != "postgres" || pg.Port != "5432" || pg.Database != "prod_db" || pg.User != "prod_user" || pg.Password != "secret" {
		t.Fatalf("postgres config %+v did not take the environment", pg)
	}
	if cfg.HTTP.Address != ":9999" {
		t.Fatalf("http address %q", cfg.HTTP.Address)
	}
}

func TestLocalConfigIsValid(t *testing.T) {
	_, file, _, _ := runtime.Caller(0)
	t.Setenv("CONFIG_PATH", filepath.Join(filepath.Dir(file), "..", "..", "config", "local.yaml"))
	if _, err := config.New(); err != nil {
		t.Fatal(err)
	}
}
