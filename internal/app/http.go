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

// HTTPComponent returns the component that runs server. Long-lived responses must
// end in a RegisterOnShutdown hook, or Shutdown waits out its timeout.
func HTTPComponent(name string, server *http.Server, shutdownTimeout time.Duration) lifecycle.Component {
	var listener net.Listener

	return lifecycle.Component{
		Name: name,
		Start: func(ctx context.Context) error {
			var err error
			listener, err = new(net.ListenConfig).Listen(ctx, "tcp", server.Addr)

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
