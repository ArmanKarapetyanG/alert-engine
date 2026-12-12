package httpx

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"net/http"
	"runtime/debug"
	"time"

	"github.com/gin-gonic/gin"
)

// New returns a gin engine with the explicit middleware chain of the service:
// recovery, request log, security headers. Unknown paths and methods answer in
// the error shape of the API.
func New(logger *slog.Logger) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	engine := gin.New()
	engine.HandleMethodNotAllowed = true

	engine.Use(recovery(logger), requestLog(logger), securityHeaders)

	engine.NoRoute(func(c *gin.Context) {
		Fail(c, http.StatusNotFound, "no such endpoint: %s %s; see /openapi.json", c.Request.Method, c.Request.URL.Path)
	})
	engine.NoMethod(func(c *gin.Context) {
		Fail(c, http.StatusMethodNotAllowed, "method %s is not allowed on %s; see /openapi.json", c.Request.Method, c.Request.URL.Path)
	})

	return engine
}

func recovery(logger *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		defer func() {
			recovered := recover()
			if recovered == nil {
				return
			}
			// net/http uses this panic to abort a response on purpose: let it through.
			if err, ok := recovered.(error); ok && errors.Is(err, http.ErrAbortHandler) {
				panic(recovered)
			}
			logger.Error("panic", "method", c.Request.Method, "route", c.FullPath(), "panic", recovered, "stack", string(debug.Stack()))
			if !c.Writer.Written() {
				Fail(c, http.StatusInternalServerError, "internal error")
				return
			}
			c.Abort()
		}()

		c.Next()
	}
}

// requestLog never records the query string, headers or body: they may carry tokens.
func requestLog(logger *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		started := time.Now()

		c.Next()

		status := c.Writer.Status()
		level := slog.LevelDebug
		switch {
		case status >= http.StatusInternalServerError:
			level = slog.LevelError
		case status >= http.StatusBadRequest:
			level = slog.LevelInfo
		}
		logger.LogAttrs(c.Request.Context(), level, "request",
			slog.String("method", c.Request.Method),
			slog.String("route", c.FullPath()),
			slog.Int("status", status),
			slog.Duration("duration", time.Since(started)),
		)
	}
}

func securityHeaders(c *gin.Context) {
	header := c.Writer.Header()
	header.Set("X-Content-Type-Options", "nosniff")
	header.Set("Referrer-Policy", "no-referrer")
	header.Set("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'")

	c.Next()
}

// Static serves the files of the UI at the root, each on its own route, so the
// API routes and the JSON 404 stay untouched.
func Static(engine *gin.Engine, files fs.FS) {
	server := http.FileServerFS(files)
	handler := func(c *gin.Context) {
		// Embedded files carry no modification time: browsers must revalidate.
		c.Header("Cache-Control", "no-cache")
		server.ServeHTTP(c.Writer, c.Request)
	}

	engine.GET("/", handler)
	engine.HEAD("/", handler)
	// The walk reads an embedded tree; it cannot fail on a valid fs.FS.
	_ = fs.WalkDir(files, ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || path == "index.html" {
			return err
		}
		engine.GET("/"+path, handler)
		engine.HEAD("/"+path, handler)

		return nil
	})
}

type healthBody struct {
	Status        string            `json:"status"`
	Version       string            `json:"version"`
	StartedAt     string            `json:"started_at"`
	UptimeSeconds int64             `json:"uptime_s"`
	Checks        map[string]string `json:"checks"`
}

// Health registers GET /api/health: the version and the result of each check
// within timeout. A failed check answers 503; its error stays in the log.
func Health(engine *gin.Engine, version string, timeout time.Duration, checks map[string]func(context.Context) error) {
	started := time.Now()

	engine.GET("/api/health", func(c *gin.Context) {
		ctx, cancel := context.WithTimeout(c.Request.Context(), timeout)
		defer cancel()

		body := healthBody{
			Status:        "ok",
			Version:       version,
			StartedAt:     FormatTime(started),
			UptimeSeconds: int64(time.Since(started).Seconds()),
			Checks:        make(map[string]string, len(checks)),
		}
		status := http.StatusOK
		for name, check := range checks {
			if err := check(ctx); err != nil {
				body.Checks[name] = "unavailable"
				body.Status = "degraded"
				status = http.StatusServiceUnavailable
				slog.Default().Warn("health check failed", "check", name, "error", err)

				continue
			}
			body.Checks[name] = "ok"
		}

		c.Header("Cache-Control", "no-store")
		c.JSON(status, body)
	})
}
