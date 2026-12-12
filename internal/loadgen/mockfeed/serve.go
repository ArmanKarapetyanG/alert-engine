package mockfeed

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"sync"
	"time"
)

const (
	httpReadHeaderTimeout  = 10 * time.Second
	defaultHTTPIdleTimeout = 15 * time.Second
	// shutdownGrace covers the deadlines goAway sets, which end within goAwayReadTimeout.
	shutdownGrace = goAwayReadTimeout + lingerTime
)

// Serve accepts connections on listener until ctx ends, then closes every client and returns the summary.
// The error reports a failed listener or record file.
func (f *Feed) Serve(ctx context.Context, listener net.Listener) (Summary, error) {
	server := f.httpServer()
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	stop := make(chan struct{})
	background := f.startBackground(stop)

	var err error
	select {
	case <-ctx.Done():
	case err = <-served:
	}
	f.shutdown(server, stop, background)

	summary := f.summary(time.Now())
	if closeErr := f.recorder.close(); closeErr != nil {
		err = errors.Join(err, fmt.Errorf("record: %w", closeErr))
	}

	return summary, err
}

func (f *Feed) httpServer() *http.Server {
	return &http.Server{
		Handler:           f,
		ReadHeaderTimeout: httpReadHeaderTimeout,
		IdleTimeout:       f.httpIdleTimeout, // without it a keep-alive connection idles forever
		ErrorLog:          log.New(f.log, "feed: http: ", 0),
	}
}

func (f *Feed) startBackground(stop <-chan struct{}) *sync.WaitGroup {
	var background sync.WaitGroup
	background.Go(func() { f.pump.run(stop) })
	if f.cfg.DropConn > 0 {
		background.Go(func() { f.dropLoop(stop) })
	}
	if f.cfg.StatusEvery > 0 {
		background.Go(func() { f.statusLoop(stop) })
	}

	return &background
}

// shutdown stops the ticks before the close frames, so everything counted in the summary goes out first.
func (f *Feed) shutdown(server *http.Server, stop chan struct{}, background *sync.WaitGroup) {
	conns := f.registry.close()
	stopHTTP(server)
	close(stop)
	background.Wait()
	f.stopping.Store(true)
	for _, c := range conns {
		c.goAway()
	}
	f.awaitClients()
}

// stopHTTP does not wait for hijacked connections: they are the feed's own.
func stopHTTP(server *http.Server) {
	ctx, cancel := context.WithTimeout(context.Background(), lingerTime)
	defer cancel()
	_ = server.Shutdown(ctx)
}

func (f *Feed) awaitClients() {
	gone := make(chan struct{})
	go func() {
		f.registry.conns.Wait()
		close(gone)
	}()
	timer := time.NewTimer(shutdownGrace)
	defer timer.Stop()
	select {
	case <-gone:
	case <-timer.C:
		for _, c := range f.registry.snapshot() {
			c.kill()
		}
		<-gone
	}
}
