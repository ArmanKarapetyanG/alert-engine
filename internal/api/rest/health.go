package rest

import (
	"context"
	"net/http"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/logx"
)

type healthBody struct {
	Status        string            `json:"status"`
	Version       string            `json:"version"`
	StartedAt     time.Time         `json:"started_at"`
	UptimeSeconds int64             `json:"uptime_s"`
	Streams       int64             `json:"streams"`
	Checks        map[string]string `json:"checks"`
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), s.cfg.HealthCheckTimeout)
	defer cancel()

	body := healthBody{
		Status:        "ok",
		Version:       s.cfg.Version,
		StartedAt:     s.started.UTC(),
		UptimeSeconds: int64(time.Since(s.started).Seconds()),
		Streams:       s.streams.Load(),
		Checks:        make(map[string]string, len(s.checks)),
	}
	code := http.StatusOK

	for name, check := range s.checks {
		if err := check(ctx); err != nil {
			// The error goes to the log only: the endpoint is public.
			s.logger.Warn("health check failed", logx.String("check", name), logx.Error(err))
			body.Checks[name] = "unavailable"
			body.Status = "degraded"
			code = http.StatusServiceUnavailable

			continue
		}
		body.Checks[name] = "ok"
	}

	writeJSON(w, code, body)
}
