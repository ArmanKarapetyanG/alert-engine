// Command alertd is the alert engine: feed intake, rule evaluation, the REST
// API, event streams and the UI in one process (SPEC §4).
package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/ArmanKarapetyanG/alert-engine/internal/app"
	"github.com/ArmanKarapetyanG/alert-engine/internal/buildinfo"
	"github.com/ArmanKarapetyanG/alert-engine/internal/config"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/diag"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/lifecycle"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/logx"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "-healthcheck" {
		os.Exit(healthcheck())
	}
	os.Exit(run())
}

// healthcheck lets a container without a shell probe its own readiness endpoint.
func healthcheck() int {
	cfg, err := config.New()
	if err != nil {
		log.Printf("creating config: %v", err)
		return 1
	}

	client := http.Client{Timeout: cfg.Runtime.HealthCheckTimeout}
	response, err := client.Get(fmt.Sprintf("http://127.0.0.1:%d/ready", cfg.Diag.Port))
	if err != nil {
		log.Printf("readiness: %v", err)
		return 1
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		log.Printf("readiness: %v", response.Status)
		return 1
	}

	return 0
}

func run() int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg, err := config.New()
	if err != nil {
		log.Printf("creating config: %v", err)
		return 1
	}

	logger, err := logx.New(cfg.LogMode, cfg.LogLevel)
	if err != nil {
		log.Printf("creating logger: %v", err)
		return 1
	}
	defer func() {
		if err := logger.Close(); err != nil {
			log.Printf("closing logger: %v", err)
		}
	}()
	logger.Info("starting",
		logx.String("version", buildinfo.Version),
		logx.String("http", cfg.HTTP.Address),
		logx.Int("diag_port", cfg.Diag.Port),
	)

	diagnostics := diag.NewServer(cfg.Diag, cfg.Runtime.HealthCheckTimeout)
	components, err := app.New(cfg, logger, diagnostics)
	if err != nil {
		logger.Error("create application", logx.Error(err))
		return 1
	}
	// Diagnostics starts first and stops last, so probes cover the whole run.
	diagnosticsHTTP := app.HTTPComponent("diagnostics", diagnostics.HTTP(), cfg.HTTP.ShutdownTimeout)
	components = append([]lifecycle.Component{diagnosticsHTTP}, components...)

	options := lifecycle.Options{
		StartTimeout: cfg.Runtime.StartupTimeout,
		StopTimeout:  cfg.Runtime.StopTimeout,
	}
	if err := lifecycle.Run(ctx, options, components...); err != nil {
		logger.Error("stopped with an error", logx.Error(err))
		return 1
	}
	logger.Info("stopped")

	return 0
}
