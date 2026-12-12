// Package diag serves liveness, readiness, Prometheus metrics and pprof on a side port (SPEC §13.1).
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

const readHeaderTimeout = 5 * time.Second

// Config selects the diagnostics listener.
type Config struct {
	Port int `yaml:"port" env:"PORT"`
}

// Check reports whether a dependency is usable.
type Check func(context.Context) error

// Server exposes /live, /ready, /metrics and /debug/pprof.
type Server struct {
	port         int
	checkTimeout time.Duration

	mu     sync.RWMutex // guards checks
	checks map[string]Check
}

// NewServer creates a diagnostics server whose readiness checks share one deadline.
func NewServer(cfg Config, checkTimeout time.Duration) *Server {
	return &Server{port: cfg.Port, checkTimeout: checkTimeout, checks: map[string]Check{}}
}

// RegisterReady adds a named readiness check.
func (s *Server) RegisterReady(name string, check Check) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.checks[name] = check
}

// HTTP returns the server for the process lifecycle; it has no write timeout, so CPU profiles run in full.
func (s *Server) HTTP() *http.Server {
	return &http.Server{
		Addr:              fmt.Sprintf(":%d", s.port),
		Handler:           s.routes(),
		ReadHeaderTimeout: readHeaderTimeout,
	}
}

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /live", live)
	mux.HandleFunc("GET /ready", s.ready)
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /debug/pprof/", pprof.Index)
	mux.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("POST /debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)

	return mux
}

func live(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), s.checkTimeout)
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
