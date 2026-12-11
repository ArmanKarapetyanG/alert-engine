package app

import (
	"context"
	"errors"
	"net"
	"net/http"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/internal/config"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/lifecycle"
)

// HTTPComponent binds the listener during startup, so an occupied port fails
// the process before later components begin work. Stop calls Shutdown, which
// first runs the server's RegisterOnShutdown hooks: that is where event
// streams are told to end, otherwise Shutdown would wait for them until its
// timeout.
func HTTPComponent(name string, server *http.Server, shutdownTimeout time.Duration) lifecycle.Component {
	var listener net.Listener

	return lifecycle.Component{
		Name: name,
		Start: func(ctx context.Context) (err error) {
			listener, err = (&net.ListenConfig{}).Listen(ctx, "tcp", server.Addr)
			return err
		},
		Run: func(context.Context) error {
			if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
				return err
			}

			return nil
		},
		Stop: func(ctx context.Context) error {
			ctx, cancel := context.WithTimeout(ctx, shutdownTimeout)
			defer cancel()

			return server.Shutdown(ctx)
		},
	}
}

func newHTTPServer(cfg config.HTTPConfig, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              cfg.Address,
		Handler:           handler,
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		ReadTimeout:       cfg.ReadTimeout,
		WriteTimeout:      cfg.WriteTimeout,
		IdleTimeout:       cfg.IdleTimeout,
		MaxHeaderBytes:    cfg.MaxHeaderBytes,
	}
}
