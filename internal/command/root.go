// Package command holds the run modes of alertd as cobra commands.
package command

import (
	"fmt"
	"log/slog"
	"os"

	"github.com/spf13/cobra"

	"github.com/ArmanKarapetyanG/alert-engine/internal/buildinfo"
)

// Execute runs the command named on the command line and returns the exit code.
func Execute() int {
	root := &cobra.Command{
		Use:           "alertd",
		Short:         "Rule-based alert engine on the Twelve Data market feed",
		Version:       buildinfo.Version,
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.AddCommand(serveCommand(), healthcheckCommand(), probeCommand())

	if err := root.Execute(); err != nil {
		fmt.Fprintf(os.Stderr, "alertd: %v\n", err)
		return 1
	}

	return 0
}

// newLogger builds the process logger: mode is "json", the default, or "console".
func newLogger(mode, level string) (*slog.Logger, error) {
	var minLevel slog.Level
	if err := minLevel.UnmarshalText([]byte(level)); err != nil {
		return nil, fmt.Errorf("parse log level: %w", err)
	}
	options := &slog.HandlerOptions{Level: minLevel}

	switch mode {
	case "", "json":
		return slog.New(slog.NewJSONHandler(os.Stdout, options)), nil
	case "console":
		return slog.New(slog.NewTextHandler(os.Stdout, options)), nil
	default:
		return nil, fmt.Errorf("unsupported log mode %q: use json or console", mode)
	}
}
