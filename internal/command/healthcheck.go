package command

import (
	"fmt"
	"net/http"

	"github.com/spf13/cobra"

	"github.com/ArmanKarapetyanG/alert-engine/internal/config"
)

// healthcheckCommand lets a container without a shell probe its own readiness endpoint.
func healthcheckCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "healthcheck",
		Short: "Exit 0 when the local alertd is ready",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := config.New()
			if err != nil {
				return fmt.Errorf("create config: %w", err)
			}

			request, err := http.NewRequestWithContext(cmd.Context(), http.MethodGet,
				fmt.Sprintf("http://127.0.0.1:%d/ready", cfg.Diag.Port), nil)
			if err != nil {
				return err
			}
			client := http.Client{Timeout: cfg.Runtime.HealthCheckTimeout}
			response, err := client.Do(request)
			if err != nil {
				return fmt.Errorf("readiness: %w", err)
			}
			// The body is not read: closing it cannot lose anything.
			defer func() { _ = response.Body.Close() }()
			if response.StatusCode != http.StatusOK {
				return fmt.Errorf("readiness: %s", response.Status)
			}

			return nil
		},
	}
}
