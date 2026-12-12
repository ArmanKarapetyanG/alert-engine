package command

import (
	"errors"
	"fmt"
	"log/slog"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/ArmanKarapetyanG/alert-engine/internal/app"
	"github.com/ArmanKarapetyanG/alert-engine/internal/buildinfo"
	"github.com/ArmanKarapetyanG/alert-engine/internal/config"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/diag"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/lifecycle"
)

func serveCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "serve",
		Short: "Run the engine until SIGINT or SIGTERM",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()

			cfg, err := config.New()
			if err != nil {
				return fmt.Errorf("create config: %w", err)
			}

			logger, err := newLogger(cfg.LogMode, cfg.LogLevel)
			if err != nil {
				return err
			}
			slog.SetDefault(logger)
			logger.Info("starting", "version", buildinfo.Version, "http", cfg.HTTP.Address, "diag_port", cfg.Diag.Port)

			diagnostics := diag.NewServer(cfg.Diag, cfg.Runtime.HealthCheckTimeout)
			components, err := app.New(cfg, logger, diagnostics)
			if err != nil {
				logger.Error("create application", "error", err)
				return errors.New("create application failed")
			}
			// Diagnostics starts first and stops last, so probes cover the whole run.
			diagnosticsHTTP := app.HTTPComponent("diagnostics", diagnostics.HTTP(), cfg.HTTP.ShutdownTimeout)
			components = append([]lifecycle.Component{diagnosticsHTTP}, components...)

			options := lifecycle.Options{
				StartTimeout: cfg.Runtime.StartupTimeout,
				StopTimeout:  cfg.Runtime.StopTimeout,
			}
			if err := lifecycle.Run(ctx, options, components...); err != nil {
				logger.Error("stopped with an error", "error", err)
				return errors.New("stopped with an error")
			}
			logger.Info("stopped")

			return nil
		},
	}
}
