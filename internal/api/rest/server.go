// Package rest serves the public HTTP surface: the API, server-sent event
// streams and the embedded UI.
package rest

import (
	"context"
	"encoding/json"
	"io/fs"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/logx"
)

// Config tunes the handlers.
type Config struct {
	Version            string
	HealthTimeout      time.Duration
	StreamWriteTimeout time.Duration
	MaxStreams         int64
	// TestStreamInterval is the period of /api/stream-test; zero means one second.
	TestStreamInterval time.Duration
}

// Check reports whether a dependency is usable; /api/health runs every check.
type Check func(context.Context) error

// Server holds the handlers and the state they share.
type Server struct {
	cfg     Config
	logger  *logx.Logger
	static  fs.FS
	checks  map[string]Check
	started time.Time

	streams   atomic.Int64
	closing   chan struct{}
	closeOnce sync.Once
}

// New creates the handlers; static is the file system of the UI.
func New(cfg Config, logger *logx.Logger, static fs.FS, checks map[string]Check) *Server {
	if cfg.TestStreamInterval <= 0 {
		cfg.TestStreamInterval = time.Second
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
	mux.HandleFunc("GET /api/stream-test", s.streamTest)
	mux.Handle("GET /", noCache(http.FileServerFS(s.static)))

	return securityHeaders(mux)
}

// CloseStreams ends every open event stream. Register it with
// http.Server.RegisterOnShutdown: Shutdown waits for active handlers, and an
// event stream never finishes on its own (SPEC §4.3).
func (s *Server) CloseStreams() {
	s.closeOnce.Do(func() { close(s.closing) })
}

type healthBody struct {
	Status    string            `json:"status"`
	Version   string            `json:"version"`
	StartedAt time.Time         `json:"started_at"`
	UptimeS   int64             `json:"uptime_s"`
	Streams   int64             `json:"streams"`
	Checks    map[string]string `json:"checks"`
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), s.cfg.HealthTimeout)
	defer cancel()
	body := healthBody{
		Status:    "ok",
		Version:   s.cfg.Version,
		StartedAt: s.started.UTC(),
		UptimeS:   int64(time.Since(s.started).Seconds()),
		Streams:   s.streams.Load(),
		Checks:    make(map[string]string, len(s.checks)),
	}
	code := http.StatusOK
	for name, check := range s.checks {
		if err := check(ctx); err != nil {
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

type testTick struct {
	N           uint64    `json:"n"`
	ResumedFrom uint64    `json:"resumed_from"`
	Version     string    `json:"version"`
	SentAt      time.Time `json:"sent_at"`
}

// streamTest is a counter that proves, before any engine exists, what alert
// delivery will rely on: events pass the proxy one at a time, the resume point
// reaches the server after every kind of reconnect, and a stream neither dies
// on the server's timeouts nor holds up a shutdown.
func (s *Server) streamTest(w http.ResponseWriter, r *http.Request) {
	if s.streams.Add(1) > s.cfg.MaxStreams {
		s.streams.Add(-1)
		http.Error(w, "too many open streams", http.StatusServiceUnavailable)

		return
	}
	defer s.streams.Add(-1)

	stream, err := openStream(w, s.cfg.StreamWriteTimeout)
	if err != nil {
		return
	}
	resumed := resumePoint(r)
	ticker := time.NewTicker(s.cfg.TestStreamInterval)
	defer ticker.Stop()
	for n := resumed + 1; ; n++ {
		select {
		case <-r.Context().Done():
			return
		case <-s.closing:
			return
		case <-ticker.C:
		}
		data, err := json.Marshal(testTick{N: n, ResumedFrom: resumed, Version: s.cfg.Version, SentAt: time.Now().UTC()})
		if err != nil {
			return
		}
		if err = stream.event(n, "tick", data); err != nil {
			return
		}
	}
}

// resumePoint returns the last event the client has seen: the Last-Event-ID
// header that EventSource sends when it reconnects by itself, otherwise the
// after parameter that the UI sets when it has to reopen the stream by hand.
func resumePoint(r *http.Request) uint64 {
	for _, value := range []string{r.Header.Get("Last-Event-ID"), r.URL.Query().Get("after")} {
		if n, err := strconv.ParseUint(value, 10, 64); err == nil {
			return n
		}
	}

	return 0
}

// eventStream writes server-sent events, each under its own write deadline.
type eventStream struct {
	w       http.ResponseWriter
	rc      *http.ResponseController
	timeout time.Duration
	buf     []byte
}

// openStream starts an event stream. The server's WriteTimeout would cut the
// response in the middle of the stream, so every write sets its own deadline
// instead. ReadTimeout needs nothing: once the handler runs, net/http clears
// the read deadline of a request without a body.
func openStream(w http.ResponseWriter, writeTimeout time.Duration) (*eventStream, error) {
	rc := http.NewResponseController(w)
	header := w.Header()
	header.Set("Content-Type", "text/event-stream")
	header.Set("Cache-Control", "no-cache")
	header.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	stream := &eventStream{w: w, rc: rc, timeout: writeTimeout}

	return stream, stream.write([]byte("retry: 1000\n\n"))
}

func (e *eventStream) event(id uint64, name string, data []byte) error {
	e.buf = append(e.buf[:0], "id: "...)
	e.buf = strconv.AppendUint(e.buf, id, 10)
	e.buf = append(e.buf, "\nevent: "...)
	e.buf = append(e.buf, name...)
	e.buf = append(e.buf, "\ndata: "...)
	e.buf = append(e.buf, data...)
	e.buf = append(e.buf, "\n\n"...)

	return e.write(e.buf)
}

func (e *eventStream) write(p []byte) error {
	if err := e.rc.SetWriteDeadline(time.Now().Add(e.timeout)); err != nil {
		return err
	}
	if _, err := e.w.Write(p); err != nil {
		return err
	}

	return e.rc.Flush()
}

func writeJSON(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}

// securityHeaders matters because the service is public and unauthenticated:
// anything a stranger stores must never run in a viewer's browser.
func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		header := w.Header()
		header.Set("X-Content-Type-Options", "nosniff")
		header.Set("Referrer-Policy", "no-referrer")
		header.Set("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'")
		next.ServeHTTP(w, r)
	})
}

// noCache makes browsers revalidate the embedded UI: embedded files carry no
// modification time, and a stale script after a deploy confuses a demo.
func noCache(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-cache")
		next.ServeHTTP(w, r)
	})
}
