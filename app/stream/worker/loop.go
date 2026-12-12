// Package worker is the stream event loop: one goroutine owns the tick engine
// and handles one event at a time, committing what each event changed before
// it answers the sender.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/ArmanKarapetyanG/alert-engine/app/market"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule"
	"github.com/ArmanKarapetyanG/alert-engine/app/stream"
	"github.com/ArmanKarapetyanG/alert-engine/app/stream/service"
)

const (
	inboxSize     = 1024
	maxBatch      = 2048
	flushInterval = time.Second
	pruneInterval = 10 * time.Minute
)

var (
	ticksTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "alertd_stream_ticks_total", Help: "Ticks evaluated, by source.",
	}, []string{"source"})
	alertsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "alertd_stream_alerts_total", Help: "Alerts committed by the stream.",
	})
	commitFailures = promauto.NewCounter(prometheus.CounterOpts{
		Name: "alertd_stream_commit_failures_total", Help: "Commits that failed; each reloads the engine.",
	})
)

var errStopped = errors.New("the stream event loop has stopped")

// Store persists what the engine changed and gives it back after a restart.
type Store interface {
	Load(ctx context.Context) (stream.State, error)
	Save(ctx context.Context, c stream.Commit) error
	// Prune drops stored history the engine no longer needs.
	Prune(ctx context.Context) error
}

// RuleSource lists every stored rule.
type RuleSource interface {
	All(ctx context.Context) ([]rule.Rule, error)
}

// request is an event that waits for its result. apply runs on the loop goroutine.
type request struct {
	apply func(now time.Time) (commit stream.Commit, save bool, err error)
	reply chan error
}

// Loop is the stream event loop.
type Loop struct {
	engine  *service.Engine
	store   Store
	rules   RuleSource
	history History // nil: series warm up from ticks only
	feed    <-chan market.Tick
	logger  *slog.Logger
	inbox   chan request
	done    chan struct{}
	symbols atomic.Pointer[[]string]
	changed chan struct{}
	stale   bool // the last commit failed and the reload too: memory may be ahead of the database

	warmQueue  []stream.Series // series waiting for a fetch slot
	warming    int             // fetches in flight
	warmed     chan warmed
	retryDelay time.Duration
	workers    sync.WaitGroup // fetches and the pruner: Run returns after they stop
}

// New builds the loop; Start loads its state and Run handles events. A nil history turns warm-up off.
func New(engine *service.Engine, store Store, rules RuleSource, history History, feed <-chan market.Tick, logger *slog.Logger) *Loop {
	l := &Loop{
		engine:     engine,
		store:      store,
		rules:      rules,
		history:    history,
		feed:       feed,
		logger:     logger,
		inbox:      make(chan request, inboxSize),
		done:       make(chan struct{}),
		changed:    make(chan struct{}, 1),
		warmed:     make(chan warmed, maxWarmups),
		retryDelay: warmRetryDelay,
	}
	l.symbols.Store(&[]string{})

	return l
}

// Start loads the stored rules and state into the engine and publishes the first live symbols.
func (l *Loop) Start(ctx context.Context) error {
	return l.reload(ctx)
}

// Run handles events until ctx ends.
func (l *Loop) Run(ctx context.Context) error {
	defer close(l.done)
	defer l.workers.Wait()
	flush := time.NewTicker(flushInterval)
	defer flush.Stop()
	batch := make([]market.Tick, 0, maxBatch)

	l.workers.Go(func() {
		prune := time.NewTicker(pruneInterval)
		defer prune.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-prune.C:
				if err := l.store.Prune(ctx); err != nil && ctx.Err() == nil {
					l.logger.Warn("stream history prune failed", "error", err)
				}
			}
		}
	})

	for {
		// Every event can create series (a rule, a reload); Pending is empty otherwise.
		l.warmUp(ctx)

		select {
		case <-ctx.Done():
			return nil

		case w := <-l.warmed:
			l.applyWarm(ctx, w)

		case req := <-l.inbox:
			req.reply <- l.handle(ctx, req.apply)

		case t, ok := <-l.feed:
			if !ok {
				l.feed = nil
				continue
			}
			batch = append(batch[:0], t)
		drain:
			for len(batch) < maxBatch {
				select {
				case t, ok := <-l.feed:
					if !ok {
						l.feed = nil
						break drain
					}
					batch = append(batch, t)
				default:
					break drain
				}
			}
			ticks := batch
			_ = l.handle(ctx, func(now time.Time) (stream.Commit, bool, error) {
				commit, err := l.engine.Ticks(ticks, false, now)
				ticksTotal.WithLabelValues("feed").Add(float64(len(ticks)))
				return commit, false, err
			})

		case <-flush.C:
			_ = l.handle(ctx, func(time.Time) (stream.Commit, bool, error) {
				symbols := l.engine.Flush()
				return stream.Commit{Symbols: symbols}, len(symbols) > 0, nil
			})
		}
	}
}

// handle applies one event and commits what it changed. A failed commit reloads
// the engine from the store, so memory never runs ahead of the database.
func (l *Loop) handle(ctx context.Context, apply func(time.Time) (stream.Commit, bool, error)) error {
	if l.stale {
		if err := l.reload(ctx); err != nil {
			return fmt.Errorf("stream state is being reloaded: %w", err)
		}
	}

	// The clock's full precision, like a feed tick's arrival time: detected_at is never before triggered_at.
	commit, save, err := apply(time.Now().UTC())
	if err != nil {
		return err
	}

	// Only the last price changed: the flush timer stores it, a tick costs no SQL.
	if !save && len(commit.Alerts) == 0 && len(commit.Rules) == 0 && len(commit.Candles) == 0 && len(commit.News) == 0 {
		return nil
	}
	commit.Symbols = append(commit.Symbols, l.engine.Flush()...)

	if err := l.store.Save(ctx, commit); err != nil {
		commitFailures.Inc()
		l.logger.Error("stream commit failed, reloading the engine", "alerts", len(commit.Alerts), "error", err)
		if rerr := l.reload(ctx); rerr != nil {
			l.stale = true
			l.logger.Error("stream reload failed", "error", rerr)
		}
		return fmt.Errorf("commit stream state: %w", err)
	}
	alertsTotal.Add(float64(len(commit.Alerts)))

	return nil
}

func (l *Loop) reload(ctx context.Context) error {
	rules, err := l.rules.All(ctx)
	if err != nil {
		return fmt.Errorf("load rules: %w", err)
	}

	state, err := l.store.Load(ctx)
	if err != nil {
		return fmt.Errorf("load stream state: %w", err)
	}

	forgotten := l.engine.Restore(rules, state)
	l.warmQueue = l.warmQueue[:0] // Restore lists every live series as pending again
	l.stale = false
	l.publishSymbols()

	// What a deleted rule left behind (its event was lost in a crash) goes now, so
	// that a restart after a new rule on the same symbol cannot bring it back.
	if !forgotten.Empty() {
		if err := l.store.Save(ctx, stream.Commit{Forgotten: forgotten}); err != nil {
			l.logger.Warn("stored state without a rule was not deleted", "error", err)
		}
	}

	return nil
}

func (l *Loop) publishSymbols() {
	live := l.engine.LiveSymbols()
	l.symbols.Store(&live)
	select {
	case l.changed <- struct{}{}:
	default:
	}
}

// Submit applies a strict batch from POST /eval/ticks and returns once its
// commit is stored. A bad tick is a *service.TickError and changes nothing.
func (l *Loop) Submit(ctx context.Context, ticks []market.Tick) error {
	return l.call(ctx, func(now time.Time) (stream.Commit, bool, error) {
		commit, err := l.engine.Ticks(ticks, true, now)
		if err == nil {
			ticksTotal.WithLabelValues("eval").Add(float64(len(ticks)))
		}
		return commit, true, err
	})
}

// SubmitDaily applies one daily step and returns once its commit is stored.
func (l *Loop) SubmitDaily(ctx context.Context, step stream.DailyStep) error {
	return l.call(ctx, func(now time.Time) (stream.Commit, bool, error) {
		return l.engine.Daily(step, now), false, nil
	})
}

// RuleCreated watches a new rule; it subscribes to the rule.Created topic.
func (l *Loop) RuleCreated(ctx context.Context, e rule.Created) error {
	return l.call(ctx, func(time.Time) (stream.Commit, bool, error) {
		if l.engine.AddRule(e.Rule) {
			l.publishSymbols()
		}
		return stream.Commit{}, false, nil
	})
}

// RuleDeleted stops watching a rule and deletes the stored state only it kept alive;
// it subscribes to the rule.Deleted topic.
func (l *Loop) RuleDeleted(ctx context.Context, e rule.Deleted) error {
	return l.call(ctx, func(time.Time) (stream.Commit, bool, error) {
		forgotten, liveChanged := l.engine.RemoveRule(e.RuleID)
		if liveChanged {
			l.publishSymbols()
		}
		return stream.Commit{Forgotten: forgotten}, !forgotten.Empty(), nil
	})
}

// Symbols returns the non-EVAL symbols the feed should subscribe to. The slice must not be modified.
func (l *Loop) Symbols() []string {
	return *l.symbols.Load()
}

// SymbolsChanged receives a value after Symbols changed; the loop never waits for the reader.
func (l *Loop) SymbolsChanged() <-chan struct{} {
	return l.changed
}

func (l *Loop) call(ctx context.Context, apply func(time.Time) (stream.Commit, bool, error)) error {
	req := request{apply: apply, reply: make(chan error, 1)}
	select {
	case l.inbox <- req:
	case <-l.done:
		return errStopped
	case <-ctx.Done():
		return ctx.Err()
	}

	select {
	case err := <-req.reply:
		return err
	case <-l.done:
		select {
		case err := <-req.reply: // the loop answered just before it stopped
			return err
		default:
			return errStopped
		}
	case <-ctx.Done():
		return ctx.Err()
	}
}
