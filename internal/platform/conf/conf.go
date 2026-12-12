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

const (
	pathVariable = "CONFIG_PATH"
	defaultPath  = "config/local.yaml"
)

// Load fills target from the YAML file named by <prefix>CONFIG_PATH, then from
// prefixed environment variables, and validates it when it has a Validate method.
func Load(target any, prefix string) error {
	if err := decodeFile(filePath(prefix), target); err != nil {
		return err
	}
	if err := env.ParseWithOptions(target, env.Options{Prefix: prefix}); err != nil {
		return fmt.Errorf("apply environment: %w", err)
	}

	return validate(target)
}

func filePath(prefix string) string {
	if path := os.Getenv(prefix + pathVariable); path != "" {
		return path
	}

	return defaultPath
}

func decodeFile(path string, target any) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	// An empty file decodes to io.EOF: every setting may come from the environment.
	if err := yaml.NewDecoder(file).Decode(target); err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("parse %s: %w", path, err)
	}

	return nil
}

func validate(target any) error {
	validator, ok := target.(interface{ Validate() error })
	if !ok {
		return nil
	}

	return validator.Validate()
}
