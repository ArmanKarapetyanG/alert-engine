// Package config holds the settings of alertd: a YAML file named by
// CONFIG_PATH, overridden by environment variables (SPEC §19.1).
package config

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/conf"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/diag"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/pgpool"
)

// AppConfig holds application settings loaded from YAML and environment variables.
type AppConfig struct {
	AppName  string        `yaml:"appName" env:"APP_NAME"`
	Env      string        `yaml:"env" env:"ENV"`
	LogMode  string        `yaml:"logMode" env:"LOG_MODE"`
	LogLevel string        `yaml:"logLevel" env:"LOG_LEVEL"`
	HTTP     HTTPConfig    `yaml:"http" envPrefix:"HTTP_"`
	Diag     diag.Config   `yaml:"diag" envPrefix:"DIAG_"`
	Postgres pgpool.Config `yaml:"postgres" envPrefix:"POSTGRES_"`
	Runtime  RuntimeConfig `yaml:"runtime" envPrefix:"RUNTIME_"`
}

// HTTPConfig controls the public listener: the API, event streams and the UI.
type HTTPConfig struct {
	Address           string        `yaml:"address" env:"ADDRESS"`
	ReadHeaderTimeout time.Duration `yaml:"readHeaderTimeout" env:"READ_HEADER_TIMEOUT"`
	ReadTimeout       time.Duration `yaml:"readTimeout" env:"READ_TIMEOUT"`
	WriteTimeout      time.Duration `yaml:"writeTimeout" env:"WRITE_TIMEOUT"`
	IdleTimeout       time.Duration `yaml:"idleTimeout" env:"IDLE_TIMEOUT"`
	// ShutdownTimeout bounds http.Server.Shutdown after the event streams are
	// closed; it only has to cover ordinary requests.
	ShutdownTimeout time.Duration `yaml:"shutdownTimeout" env:"SHUTDOWN_TIMEOUT"`
	MaxHeaderBytes  int           `yaml:"maxHeaderBytes" env:"MAX_HEADER_BYTES"`
	// StreamWriteTimeout is the deadline of each write to an event stream; it
	// replaces WriteTimeout, which would otherwise cut every stream.
	StreamWriteTimeout time.Duration `yaml:"streamWriteTimeout" env:"STREAM_WRITE_TIMEOUT"`
	MaxStreams         int64         `yaml:"maxStreams" env:"MAX_STREAMS"`
}

// RuntimeConfig bounds process start-up, shutdown and probes.
type RuntimeConfig struct {
	HealthCheckTimeout time.Duration `yaml:"healthCheckTimeout" env:"HEALTH_CHECK_TIMEOUT"`
	StartupTimeout     time.Duration `yaml:"startupTimeout" env:"STARTUP_TIMEOUT"`
	// StopTimeout bounds the whole shutdown; keep it below the container's
	// stop_grace_period, or the process is killed before it drains.
	StopTimeout time.Duration `yaml:"stopTimeout" env:"STOP_TIMEOUT"`
}

// New loads YAML configuration, applies environment overrides, and validates it.
func New() (*AppConfig, error) {
	cfg := &AppConfig{}
	if err := conf.Load(cfg, ""); err != nil {
		return nil, fmt.Errorf("load configuration: %w", err)
	}

	return cfg, nil
}

// Validate checks the settings before any component starts.
func (c *AppConfig) Validate() error {
	var errs []error
	if strings.TrimSpace(c.AppName) == "" {
		errs = append(errs, errors.New("appName is required"))
	}
	if c.Diag.Port <= 0 || c.Diag.Port > math.MaxUint16 {
		errs = append(errs, errors.New("diag.port must be a TCP port"))
	}
	if c.HTTP.ShutdownTimeout >= c.Runtime.StopTimeout {
		errs = append(errs, errors.New("http.shutdownTimeout must be shorter than runtime.stopTimeout"))
	}

	return errors.Join(append(errs, c.HTTP.validate(), c.Runtime.validate(), validatePostgres(c.Postgres))...)
}

func (c *HTTPConfig) validate() error {
	if c.Address == "" {
		return errors.New("http.address is required")
	}
	for name, d := range map[string]time.Duration{
		"readHeaderTimeout":  c.ReadHeaderTimeout,
		"readTimeout":        c.ReadTimeout,
		"writeTimeout":       c.WriteTimeout,
		"idleTimeout":        c.IdleTimeout,
		"shutdownTimeout":    c.ShutdownTimeout,
		"streamWriteTimeout": c.StreamWriteTimeout,
	} {
		if d <= 0 {
			return fmt.Errorf("http.%s must be positive", name)
		}
	}
	if c.MaxHeaderBytes <= 0 || c.MaxStreams <= 0 {
		return errors.New("http.maxHeaderBytes and http.maxStreams must be positive")
	}

	return nil
}

func (c *RuntimeConfig) validate() error {
	if c.HealthCheckTimeout <= 0 || c.StartupTimeout <= 0 || c.StopTimeout <= 0 {
		return errors.New("runtime.healthCheckTimeout, startupTimeout and stopTimeout must be positive")
	}

	return nil
}

func validatePostgres(pg pgpool.Config) error {
	if err := pg.Validate(); err != nil {
		return fmt.Errorf("postgres: %w", err)
	}
	if pg.MaxOpenConns < 0 || pg.MaxOpenConns > math.MaxInt32 {
		return errors.New("postgres.maxOpenConns must fit a nonnegative pgx int32 connection count")
	}
	if pg.ConnMaxLifeTime < 0 || pg.ConnMaxIdleTime < 0 {
		return errors.New("postgres connection lifetimes must not be negative")
	}

	return nil
}
