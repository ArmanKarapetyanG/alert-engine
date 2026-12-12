package mockfeed

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/ws"
)

// pumper is the goroutine that sends prices: synthetic or replayed.
type pumper interface {
	run(stop <-chan struct{})
	target(now time.Time) float64 // ticks per second
	meanTarget(from, to time.Time) float64
	sentBySymbol() []int64 // valid after run returned
}

// Feed is one mock feed run. Serve it once.
type Feed struct {
	cfg Config
	log io.Writer

	universe *universe
	registry *registry
	pump     pumper
	recorder *recorder // nil without --record

	stats    counters
	start    time.Time // the run's clock
	stopping atomic.Bool
	room     chan struct{} // capacity 1: a writer took a queue that had reached queueLimit

	writeTimeout    time.Duration
	httpIdleTimeout time.Duration
}

// New builds the feed and starts the run's clock, so Serve should follow at once.
func New(cfg Config) (*Feed, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	f := &Feed{
		cfg:             cfg,
		log:             cfg.Log,
		room:            make(chan struct{}, 1),
		writeTimeout:    ws.WriteTimeout,
		httpIdleTimeout: defaultHTTPIdleTimeout,
	}
	if f.log == nil {
		f.log = io.Discard
	}
	if err := f.buildPump(); err != nil {
		return nil, err
	}
	if err := f.startRecorder(); err != nil {
		return nil, err
	}
	f.noteMessageLimit()
	f.start = time.Now()

	return f, nil
}

func (f *Feed) buildPump() error {
	if f.cfg.ReplayPath == "" {
		f.universe = syntheticUniverse(f.cfg.Prefix, f.cfg.Symbols)
		f.registry = newRegistry(f.cfg.Symbols, f.cfg.MaxConns)
		f.pump = newSynthPump(f)

		return nil
	}
	rec, err := loadRecording(f.cfg.ReplayPath)
	if err != nil {
		return err
	}
	f.universe = replayUniverse(rec.names, rec.entries)
	f.registry = newRegistry(f.universe.size(), f.cfg.MaxConns)
	f.pump = newReplayPump(f, rec)

	return nil
}

func (f *Feed) startRecorder() error {
	if f.cfg.RecordPath == "" {
		return nil
	}
	rec, err := openRecorder(f.cfg.RecordPath, f.log)
	if err != nil {
		return err
	}
	f.recorder = rec
	if peak := f.cfg.Rate * f.cfg.Profile.Max(); peak > recordWarnRate {
		fmt.Fprintf(f.log, "feed: warning: --record at a peak of %.0f ticks/s writes a line per tick and slows the pump; it is meant for rates up to %d\n", peak, recordWarnRate)
	}

	return nil
}

// noteMessageLimit warns of close 1009: the adapter of SPEC §5.4 subscribes to its whole set in one message.
func (f *Feed) noteMessageLimit() {
	size := subscribeAllSize(f.universe.names)
	if size <= f.cfg.MaxMessage {
		return
	}
	fmt.Fprintf(f.log, "feed: note: a subscribe naming all %d symbols is %d bytes, above the %d-byte message limit, and gets close 1009; the live feed takes up to 1 MB: raise --max-message (up to %d), or use --firehose\n",
		f.universe.size(), size, f.cfg.MaxMessage, MaxMessageLimit)
}

// subscribeAllSize is the length of a subscribe message naming every symbol.
func subscribeAllSize(names []string) int {
	size := len(`{"action":"subscribe","params":{"symbols":""}}`) + len(names) - 1
	for _, name := range names {
		size += len(name)
	}

	return size
}

// Run runs `loadgen feed` until ctx ends or Duration passes, then writes the summary.
func Run(ctx context.Context, cfg Config) error {
	f, err := New(cfg)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		_ = f.recorder.close()
		return err
	}
	fmt.Fprintf(f.log, "feed: listening on %s: %s\n", listener.Addr(), f.describe())

	ctx, cancel := withDuration(ctx, cfg.Duration)
	defer cancel()
	summary, err := f.Serve(ctx, listener)
	if cfg.SummaryPath != "" {
		if writeErr := summary.WriteFile(cfg.SummaryPath); writeErr != nil {
			err = errors.Join(err, fmt.Errorf("summary: %w", writeErr))
		}
	}
	fmt.Fprintln(f.log, summary.Line())

	return err
}

func withDuration(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if d <= 0 {
		return ctx, func() {}
	}

	return context.WithTimeout(ctx, d)
}

func (f *Feed) describe() string {
	cfg := f.cfg
	if cfg.ReplayPath != "" {
		return fmt.Sprintf("replay %s, %d symbols, speed %gx", cfg.ReplayPath, f.universe.size(), cfg.Speed)
	}

	return fmt.Sprintf("%d symbols %s..%s, rate %g/s, profile %q, seed %d, ts-step %s",
		cfg.Symbols, f.universe.names[0], f.universe.names[cfg.Symbols-1], cfg.Rate, cfg.Profile.String(), cfg.Seed, cfg.TSStep)
}
