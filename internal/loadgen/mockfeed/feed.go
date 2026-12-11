package mockfeed

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/ws"
)

// pumper is the goroutine that sends prices: synthetic or replayed.
type pumper interface {
	run(stop <-chan struct{})
	target(now time.Time) float64          // nominal ticks per second at now
	meanTarget(from, to time.Time) float64 // target averaged over [from, to]
	sentBySymbol() []int64                 // valid after run returned
}

const (
	// httpIdle is how long a keep-alive HTTP connection (a /status poller)
	// may idle between requests before the server closes it.
	httpIdle = 15 * time.Second
	// httpHeader bounds the wait for a request's header.
	httpHeader = 10 * time.Second
)

// Feed is one mock feed run. Serve it once.
type Feed struct {
	cfg   Config
	log   io.Writer
	uni   *universe
	reg   *registry
	pump  pumper
	rec   *recorder // nil without --record
	stats counters
	start time.Time // the run's clock: profile, stalls and the summary count from here

	stopping     atomic.Bool   // the run is ending: stalls are over, close frames go out at once
	room         chan struct{} // capacity 1: a writer took a queue that had reached queueLimit
	writeTimeout time.Duration // ws.WriteTimeout; tests shorten it
	httpIdle     time.Duration // httpIdle; tests shorten it
}

// New builds the universe and the pump; with --replay it reads the file and
// with --record it creates the record file. The run's clock starts here, so
// Serve should follow at once.
func New(cfg Config) (*Feed, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	f := &Feed{cfg: cfg, log: cfg.Log, room: make(chan struct{}, 1), writeTimeout: ws.WriteTimeout, httpIdle: httpIdle}
	if f.log == nil {
		f.log = io.Discard
	}
	if cfg.ReplayPath != "" {
		rec, err := loadRecording(cfg.ReplayPath)
		if err != nil {
			return nil, err
		}
		f.uni = replayUniverse(rec.names, rec.entries)
		f.reg = newRegistry(f.uni.size(), cfg.MaxConns)
		f.pump = newReplayPump(f, rec)
	} else {
		f.uni = syntheticUniverse(cfg.Prefix, cfg.Symbols)
		f.reg = newRegistry(cfg.Symbols, cfg.MaxConns)
		f.pump = newSynthPump(f)
	}
	if cfg.RecordPath != "" {
		rec, err := openRecorder(cfg.RecordPath, f.log)
		if err != nil {
			return nil, err
		}
		f.rec = rec
		if peak := cfg.Rate * cfg.Profile.Max(); peak > recordWarnRate {
			fmt.Fprintf(f.log, "feed: warning: --record at a peak of %.0f ticks/s writes a line per tick and slows the pump; it is meant for rates up to %d\n", peak, recordWarnRate)
		}
	}
	// The adapter of SPEC §5.4 subscribes to its whole set in one message,
	// which the live feed takes up to 1 MB; say so before it meets a 1009.
	if size := subscribeAllSize(f.uni.names); size > cfg.MaxMessage {
		fmt.Fprintf(f.log, "feed: note: a subscribe naming all %d symbols is %d bytes, above the %d-byte message limit, and gets close 1009; the live feed takes up to 1 MB: raise --max-message (up to %d), or use --firehose\n",
			f.uni.size(), size, cfg.MaxMessage, MaxMessageLimit)
	}
	f.start = time.Now()

	return f, nil
}

// subscribeAllSize is the length of {"action":"subscribe","params":{"symbols":"A,B,..."}}
// naming every symbol.
func subscribeAllSize(names []string) int {
	size := len(`{"action":"subscribe","params":{"symbols":""}}`) + len(names) - 1
	for _, name := range names {
		size += len(name)
	}

	return size
}

// Run is `loadgen feed`: listen, serve until ctx ends or Duration passes,
// then write the summary and print its line.
func Run(ctx context.Context, cfg Config) error {
	f, err := New(cfg)
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		_ = f.rec.close()
		return err
	}
	fmt.Fprintf(f.log, "feed: listening on %s: %s\n", ln.Addr(), f.describe())
	if cfg.Duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cfg.Duration)
		defer cancel()
	}
	sum, err := f.Serve(ctx, ln)
	if cfg.SummaryPath != "" {
		if werr := sum.WriteFile(cfg.SummaryPath); werr != nil {
			err = errors.Join(err, fmt.Errorf("summary: %w", werr))
		}
	}
	fmt.Fprintln(f.log, sum.Line())

	return err
}

func (f *Feed) describe() string {
	c := f.cfg
	if c.ReplayPath != "" {
		return fmt.Sprintf("replay %s, %d symbols, speed %gx", c.ReplayPath, f.uni.size(), c.Speed)
	}

	return fmt.Sprintf("%d symbols %s..%s, rate %g/s, profile %q, seed %d, ts-step %s",
		c.Symbols, f.uni.names[0], f.uni.names[c.Symbols-1], c.Rate, c.Profile.String(), c.Seed, c.TSStep)
}

// Serve accepts connections on ln until ctx ends. Then it stops the pump,
// sends close 1001 to every client, waits briefly for them to go, and
// returns the run's summary. The error is the listener's, if it failed.
func (f *Feed) Serve(ctx context.Context, ln net.Listener) (Summary, error) {
	srv := &http.Server{
		Handler:           f,
		ReadHeaderTimeout: httpHeader,
		IdleTimeout:       f.httpIdle, // without it a keep-alive connection idles forever
		ErrorLog:          log.New(f.log, "feed: http: ", 0),
	}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()
	stop := make(chan struct{})
	var bg sync.WaitGroup
	bg.Go(func() { f.pump.run(stop) })
	if f.cfg.DropConn > 0 {
		bg.Go(func() { f.dropLoop(stop) })
	}
	if f.cfg.StatusEvery > 0 {
		bg.Go(func() { f.statusLoop(stop) })
	}
	var err error
	select {
	case <-ctx.Done():
	case err = <-served:
	}
	f.shutdown(srv, stop, &bg)
	sum := f.summary(time.Now())
	if rerr := f.rec.close(); rerr != nil {
		err = errors.Join(err, fmt.Errorf("record: %w", rerr))
	}

	return sum, err
}

// shutdown runs the end of a run in order: no new clients, no more ticks,
// then a close frame to every client behind its last ticks, so everything
// counted in the summary goes out before the close frame. The pump never
// waits on a socket and every last write is cut off after lingerTime, so a
// client that stopped reading delays the end by a second at most.
func (f *Feed) shutdown(srv *http.Server, stop chan struct{}, bg *sync.WaitGroup) {
	conns := f.reg.close()
	ctx, cancel := context.WithTimeout(context.Background(), lingerTime)
	_ = srv.Shutdown(ctx) // hijacked connections are ours, it does not wait for them
	cancel()
	close(stop)
	bg.Wait()
	f.stopping.Store(true)
	for _, c := range conns {
		goAway(c)
	}
	done := make(chan struct{})
	go func() {
		f.reg.conns.Wait()
		close(done)
	}()
	t := time.NewTimer(3 * lingerTime) // goAway's write and read deadlines end within 2
	defer t.Stop()
	select {
	case <-done:
	case <-t.C:
		for _, c := range f.reg.snapshot() {
			c.kill()
		}
		<-done
	}
}

// dropLoop closes every connection each DropConn, without a close frame, as
// a network failure or an impatient proxy would.
func (f *Feed) dropLoop(stop <-chan struct{}) {
	t := time.NewTicker(f.cfg.DropConn)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			for _, c := range f.reg.snapshot() {
				if f.drop(c) {
					f.stats.drops.Add(1)
				}
			}
		}
	}
}

// stalled reports a --stall window: every StallEvery, for Stall, the feed
// writes nothing at all to any connection, which stays open.
func (f *Feed) stalled(now time.Time) bool {
	return f.stallLeft(now) > 0
}

// stallLeft is how much of the current stall window remains at now, 0
// outside one. The end of the run ends every stall.
func (f *Feed) stallLeft(now time.Time) time.Duration {
	if f.cfg.Stall <= 0 || f.stopping.Load() {
		return 0
	}
	e := now.Sub(f.start)
	if e < f.cfg.StallEvery || e%f.cfg.StallEvery >= f.cfg.Stall {
		return 0
	}

	return f.cfg.Stall - e%f.cfg.StallEvery
}

// stalls is how many stall windows have begun by now.
func (f *Feed) stalls(now time.Time) uint64 {
	if f.cfg.Stall <= 0 {
		return 0
	}

	return uint64(now.Sub(f.start) / f.cfg.StallEvery)
}

func (f *Feed) targetRate(now time.Time) float64 {
	return f.pump.target(now)
}
