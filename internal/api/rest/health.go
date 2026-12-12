package rest

import (
	"context"
	"net/http"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/logx"
)

const (
	statusOK       = "ok"
	statusDegraded = "degraded"

	checkOK          = "ok"
	checkUnavailable = "unavailable"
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
		Status:        statusOK,
		Version:       s.cfg.Version,
		StartedAt:     s.started.UTC(),
		UptimeSeconds: int64(time.Since(s.started).Seconds()),
		Streams:       s.streams.Load(),
		Checks:        make(map[string]string, len(s.checks)),
	}
	code := http.StatusOK
	if !s.runChecks(ctx, body.Checks) {
		body.Status = statusDegraded
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, body)
}

// runChecks sends the error of a failed check to the log only: the endpoint is public.
func (s *Server) runChecks(ctx context.Context, outcomes map[string]string) bool {
	healthy := true
	for name, check := range s.checks {
		if err := check(ctx); err != nil {
			s.logger.Warn("health check failed", logx.String("check", name), logx.Error(err))
			outcomes[name] = checkUnavailable
			healthy = false

			continue
		}
		outcomes[name] = checkOK
	}

	return healthy
}
