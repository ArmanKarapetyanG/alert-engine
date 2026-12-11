// Package diag serves liveness, readiness, Prometheus metrics and pprof on a
// side port. The port is published on the host's loopback only (SPEC §13.1).
package diag

import (
	"context"
	"fmt"
	"net/http"
	"net/http/pprof"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Config selects the diagnostics listener.
type Config struct {
	Port int `yaml:"port" env:"PORT"`
}

// Check reports whether a dependency is usable.
type Check func(context.Context) error

// Server exposes /live, /ready, /metrics and /debug/pprof.
type Server struct {
	mu      sync.RWMutex
	checks  map[string]Check
	timeout time.Duration
	port    int
}

// NewServer creates a diagnostics server whose readiness checks share one deadline.
func NewServer(cfg Config, checkTimeout time.Duration) *Server {
	return &Server{checks: map[string]Check{}, timeout: checkTimeout, port: cfg.Port}
}

// RegisterReady adds a named readiness check.
func (s *Server) RegisterReady(name string, check Check) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.checks[name] = check
}

// HTTP returns the server to hand to the process lifecycle. It has no write
// timeout, so a CPU profile can run for as long as it was asked to.
func (s *Server) HTTP() *http.Server {
	const headerTimeout = 5 * time.Second

	mux := http.NewServeMux()
	mux.HandleFunc("GET /live", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /ready", s.ready)
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /debug/pprof/", pprof.Index)
	mux.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("POST /debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)

	return &http.Server{
		Addr:              fmt.Sprintf(":%d", s.port),
		Handler:           mux,
		ReadHeaderTimeout: headerTimeout,
	}
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), s.timeout)
	defer cancel()
	s.mu.RLock()
	defer s.mu.RUnlock()
	for name, check := range s.checks {
		if err := check(ctx); err != nil {
			http.Error(w, fmt.Sprintf("%s: %v", name, err), http.StatusServiceUnavailable)
			return
		}
	}
	w.WriteHeader(http.StatusOK)
}
