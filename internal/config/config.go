// Package config holds the settings of alertd.
package config

import (
	"errors"
	"fmt"
	"math"
	"os"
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

	TwelveData TwelveDataConfig `yaml:"twelveData" envPrefix:"TD_"`
	Eval       EvalConfig       `yaml:"eval" envPrefix:"EVAL_"`
}

// HTTPConfig controls the public listener: the API and the UI.
type HTTPConfig struct {
	Address           string        `yaml:"address" env:"ADDRESS"`
	ReadHeaderTimeout time.Duration `yaml:"readHeaderTimeout" env:"READ_HEADER_TIMEOUT"`
	ReadTimeout       time.Duration `yaml:"readTimeout" env:"READ_TIMEOUT"`
	WriteTimeout      time.Duration `yaml:"writeTimeout" env:"WRITE_TIMEOUT"`
	IdleTimeout       time.Duration `yaml:"idleTimeout" env:"IDLE_TIMEOUT"`
	ShutdownTimeout   time.Duration `yaml:"shutdownTimeout" env:"SHUTDOWN_TIMEOUT"`
	MaxHeaderBytes    int           `yaml:"maxHeaderBytes" env:"MAX_HEADER_BYTES"`
}

// TwelveDataConfig locates the market data API. The key is a secret: it comes
// from the environment or a file, never from YAML, and is never logged.
type TwelveDataConfig struct {
	WSURL            string `yaml:"wsURL" env:"WS_URL"` // empty: the feed is off
	RESTURL          string `yaml:"restURL" env:"REST_URL"`
	APIKey           string `yaml:"-" env:"API_KEY"`
	APIKeyFile       string `yaml:"apiKeyFile" env:"API_KEY_FILE"`
	CreditsPerMinute int    `yaml:"creditsPerMinute" env:"CREDITS_PER_MINUTE"`
}

// Key returns the API key, read from APIKeyFile when APIKey is empty; it is
// empty when neither is set.
func (c TwelveDataConfig) Key() (string, error) {
	if c.APIKey != "" || c.APIKeyFile == "" {
		return c.APIKey, nil
	}

	content, err := os.ReadFile(c.APIKeyFile)
	if err != nil {
		return "", fmt.Errorf("read twelveData.apiKeyFile: %w", err)
	}

	return strings.TrimSpace(string(content)), nil
}

// EvalConfig guards POST /eval/ticks; an empty Token rejects every request with 401.
type EvalConfig struct {
	Token string `yaml:"-" env:"TOKEN"`
}

// RuntimeConfig bounds process start-up, shutdown and probes.
type RuntimeConfig struct {
	HealthCheckTimeout time.Duration `yaml:"healthCheckTimeout" env:"HEALTH_CHECK_TIMEOUT"`
	StartupTimeout     time.Duration `yaml:"startupTimeout" env:"STARTUP_TIMEOUT"`
	// StopTimeout must stay below the container's stop_grace_period.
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
	if c.TwelveData.CreditsPerMinute <= 0 {
		errs = append(errs, errors.New("twelveData.creditsPerMinute must be positive"))
	}
	errs = append(errs, c.HTTP.validate(), c.Runtime.validate(), validatePostgres(c.Postgres))

	return errors.Join(errs...)
}

func (c *HTTPConfig) validate() error {
	if c.Address == "" {
		return errors.New("http.address is required")
	}
	for name, d := range map[string]time.Duration{
		"readHeaderTimeout": c.ReadHeaderTimeout,
		"readTimeout":       c.ReadTimeout,
		"writeTimeout":      c.WriteTimeout,
		"idleTimeout":       c.IdleTimeout,
		"shutdownTimeout":   c.ShutdownTimeout,
	} {
		if d <= 0 {
			return fmt.Errorf("http.%s must be positive", name)
		}
	}
	if c.MaxHeaderBytes <= 0 {
		return errors.New("http.maxHeaderBytes must be positive")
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
