// Package rest serves the public HTTP surface: the API, server-sent event
// streams and the embedded UI.
package rest

import (
	"context"
	"encoding/json"
	"io/fs"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/logx"
)

const defaultTestStreamInterval = time.Second

// Config tunes the handlers.
type Config struct {
	Version            string
	HealthCheckTimeout time.Duration
	StreamWriteTimeout time.Duration
	MaxStreams         int64
	TestStreamInterval time.Duration
}

// Check reports whether a dependency is usable.
type Check func(context.Context) error

// Server holds the handlers and the state they share.
type Server struct {
	cfg    Config
	logger *logx.Logger
	static fs.FS
	checks map[string]Check

	started   time.Time
	streams   atomic.Int64
	closing   chan struct{}
	closeOnce sync.Once
}

// New creates the handlers; static is the file system of the UI.
func New(cfg Config, logger *logx.Logger, static fs.FS, checks map[string]Check) *Server {
	if cfg.TestStreamInterval <= 0 {
		cfg.TestStreamInterval = defaultTestStreamInterval
	}

	return &Server{
		cfg:     cfg,
		logger:  logger,
		static:  static,
		checks:  checks,
		started: time.Now(),
		closing: make(chan struct{}),
	}
}

// Handler returns the routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/health", s.health)
	mux.HandleFunc("GET /api/stream-test", s.limitStreams(s.streamTest))
	mux.Handle("GET /", noCache(http.FileServerFS(s.static)))

	return securityHeaders(mux)
}

// CloseStreams ends every open event stream. Register it with
// http.Server.RegisterOnShutdown: a stream never finishes on its own (SPEC §4.3).
func (s *Server) CloseStreams() {
	s.closeOnce.Do(func() { close(s.closing) })
}

func (s *Server) limitStreams(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.streams.Add(1) > s.cfg.MaxStreams {
			s.streams.Add(-1)
			http.Error(w, "too many open streams", http.StatusServiceUnavailable)

			return
		}
		defer s.streams.Add(-1)

		next(w, r)
	}
}

func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		header := w.Header()
		header.Set("X-Content-Type-Options", "nosniff")
		header.Set("Referrer-Policy", "no-referrer")
		header.Set("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'")
		next.ServeHTTP(w, r)
	})
}

// noCache makes browsers revalidate: embedded files carry no modification time.
func noCache(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-cache")
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	// A failed write means the client has gone: nobody is left to tell.
	_ = json.NewEncoder(w).Encode(body)
}
