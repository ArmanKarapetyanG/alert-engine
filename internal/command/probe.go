package command

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/ArmanKarapetyanG/alert-engine/app/market/service"
	"github.com/ArmanKarapetyanG/alert-engine/internal/config"
)

// probeCommand sends one Twelve Data REST request through the engine's client and
// prints the answer: the tool for checking what the API really returns.
func probeCommand() *cobra.Command {
	return &cobra.Command{
		Use:     "probe <path> [key=value ...]",
		Short:   "Send one Twelve Data REST request and print the response",
		Example: "  alertd probe /time_series symbol=AAPL interval=1day outputsize=3",
		Args:    cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.New()
			if err != nil {
				return fmt.Errorf("create config: %w", err)
			}
			key, err := cfg.TwelveData.Key()
			if err != nil {
				return err
			}

			query := url.Values{}
			for _, arg := range args[1:] {
				name, value, ok := strings.Cut(arg, "=")
				if !ok {
					return fmt.Errorf("parameter %q: use key=value", arg)
				}
				query.Add(name, value)
			}

			client := service.New(service.Config{
				BaseURL:          cfg.TwelveData.RESTURL,
				APIKey:           key,
				CreditsPerMinute: cfg.TwelveData.CreditsPerMinute,
			}, slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug})))
			body, err := client.Raw(cmd.Context(), "/"+strings.TrimPrefix(args[0], "/"), query)
			if err != nil {
				return err
			}

			var out bytes.Buffer
			if err := json.Indent(&out, body, "", "  "); err != nil {
				return fmt.Errorf("indent response: %w", err)
			}
			out.WriteByte('\n')
			_, err = out.WriteTo(cmd.OutOrStdout())
			return err
		},
	}
}
