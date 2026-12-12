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

	if cfg.ReplayPath != "" {
		rec, err := loadRecording(cfg.ReplayPath)
		if err != nil {
			return nil, err
		}
		f.universe = replayUniverse(rec.names, rec.entries)
		f.registry = newRegistry(f.universe.size(), cfg.MaxConns)
		f.pump = newReplayPump(f, rec)
	} else {
		f.universe = syntheticUniverse(cfg.Prefix, cfg.Symbols)
		f.registry = newRegistry(cfg.Symbols, cfg.MaxConns)
		f.pump = newSynthPump(f)
	}

	if cfg.RecordPath != "" {
		rec, err := openRecorder(cfg.RecordPath, f.log)
		if err != nil {
			return nil, err
		}
		f.recorder = rec
		if peak := cfg.Rate * cfg.Profile.Max(); peak > recordWarnRate {
			_, _ = fmt.Fprintf(f.log, "feed: warning: --record at a peak of %.0f ticks/s writes a line per tick and slows the pump; it is meant for rates up to %d\n", peak, recordWarnRate)
		}
	}

	// The adapter of SPEC §5.4 subscribes to its whole set in one message: warn before it meets close 1009.
	if size := subscribeAllSize(f.universe.names); size > cfg.MaxMessage {
		_, _ = fmt.Fprintf(f.log, "feed: note: a subscribe naming all %d symbols is %d bytes, above the %d-byte message limit, and gets close 1009; the live feed takes up to 1 MB: raise --max-message (up to %d), or use --firehose\n",
			f.universe.size(), size, cfg.MaxMessage, MaxMessageLimit)
	}

	f.start = time.Now()

	return f, nil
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
	_, _ = fmt.Fprintf(f.log, "feed: listening on %s: %s\n", listener.Addr(), f.describe())

	if cfg.Duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cfg.Duration)
		defer cancel()
	}
	summary, err := f.Serve(ctx, listener)

	if cfg.SummaryPath != "" {
		if writeErr := summary.WriteFile(cfg.SummaryPath); writeErr != nil {
			err = errors.Join(err, fmt.Errorf("summary: %w", writeErr))
		}
	}
	_, _ = fmt.Fprintln(f.log, summary.Line())

	return err
}

func (f *Feed) describe() string {
	cfg := f.cfg
	if cfg.ReplayPath != "" {
		return fmt.Sprintf("replay %s, %d symbols, speed %gx", cfg.ReplayPath, f.universe.size(), cfg.Speed)
	}

	return fmt.Sprintf("%d symbols %s..%s, rate %g/s, profile %q, seed %d, ts-step %s",
		cfg.Symbols, f.universe.names[0], f.universe.names[cfg.Symbols-1], cfg.Rate, cfg.Profile.String(), cfg.Seed, cfg.TSStep)
}
