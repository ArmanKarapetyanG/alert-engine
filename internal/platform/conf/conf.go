// Package conf loads a YAML file and applies environment overrides on top.
package conf

import (
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/caarlos0/env/v11"
	"gopkg.in/yaml.v3"
)

const defaultPath = "config/local.yaml"

// Load fills target from the YAML file named by <prefix>CONFIG_PATH, then from
// prefixed environment variables, and validates it when it has a Validate method.
func Load(target any, prefix string) error {
	path := os.Getenv(prefix + "CONFIG_PATH")
	if path == "" {
		path = defaultPath
	}

	file, err := os.Open(path)
	if err != nil {
		return err
	}
	// Closing a file opened for reading cannot lose data.
	defer func() { _ = file.Close() }()
	// A misspelled key is an error, not a setting silently left at its zero value.
	decoder := yaml.NewDecoder(file)
	decoder.KnownFields(true)
	// An empty file decodes to io.EOF: every setting may come from the environment.
	if err = decoder.Decode(target); err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("parse %s: %w", path, err)
	}

	if err = env.ParseWithOptions(target, env.Options{Prefix: prefix}); err != nil {
		return fmt.Errorf("apply environment: %w", err)
	}

	if validator, ok := target.(interface{ Validate() error }); ok {
		return validator.Validate()
	}

	return nil
}
