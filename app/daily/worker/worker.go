// Package worker is the daily event loop: it turns daily rules and time into
// daily steps. One goroutine owns the schedule; market data is fetched by a
// bounded pool of evaluators, never on the loop goroutine.
package worker

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	dailyservice "github.com/ArmanKarapetyanG/alert-engine/app/daily/service"
	"github.com/ArmanKarapetyanG/alert-engine/app/market"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule/condition"
	"github.com/ArmanKarapetyanG/alert-engine/app/stream"
)

const (
	// inboxSize bounds the rule events waiting for the loop; at the bound the publisher waits.
	inboxSize = 1024
	// evaluators bounds the symbols fetched at once; a due symbol beyond it waits for a free one.
	evaluators = 8
	// rescanInterval is how often a symbol is evaluated again. The client's cache makes
	// a rescan free until the data can have changed (daily candles until the exchange's
	// next midnight, fundamentals 12 h, news 5 min), so it only bounds how late a change is seen.
	rescanInterval = time.Minute
)

var evaluations = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "alertd_daily_evaluations_total",
	Help: "Daily evaluations of a symbol, by result: ok, empty (no data to step on), not_found, error.",
}, []string{"result"})

var errStopped = errors.New("the daily event loop has stopped")

// Market is the daily data and the news of a symbol.
type Market interface {
	dailyservice.Market
	News(ctx context.Context, symbol string) ([]market.NewsItem, error)
}

// Rules lists every stored rule.
type Rules interface {
	All(ctx context.Context) ([]rule.Rule, error)
}

// notFound is how the market says it has no such symbol.
type notFound interface {
	NotFound() bool
}

// Worker is the daily event loop.
type Worker struct {
	market Market
	rules  Rules
	submit func(context.Context, stream.DailyStep) error
	logger *slog.Logger
	rescan time.Duration
	now    func() time.Time

	inbox   chan func()
	results chan string // the symbol whose evaluation finished
	done    chan struct{}

	// Owned by the loop goroutine (by Start before Run). Bounded by the rules.
	symbols map[string]*symbolState
	byID    map[int64]*rule.Rule
	running int
}

type symbolState struct {
	rules   []*rule.Rule
	due     time.Time // the zero time: at once
	running bool
	stale   bool // a rule was added while the symbol was being evaluated
}

// New builds the worker; submit evaluates and stores one step (the stream loop's SubmitDaily).
func New(market Market, rules Rules, submit func(context.Context, stream.DailyStep) error, logger *slog.Logger) *Worker {
	return &Worker{
		market:  market,
		rules:   rules,
		submit:  submit,
		logger:  logger,
		rescan:  rescanInterval,
		now:     time.Now,
		inbox:   make(chan func(), inboxSize),
		results: make(chan string, evaluators),
		done:    make(chan struct{}),
		symbols: make(map[string]*symbolState),
		byID:    make(map[int64]*rule.Rule),
	}
}

// Start loads every stored rule; their symbols are due at once.
func (w *Worker) Start(ctx context.Context) error {
	rules, err := w.rules.All(ctx)
	if err != nil {
		return err
	}
	for i := range rules {
		w.add(&rules[i])
	}
	return nil
}

// Run handles rule events, starts due evaluations and reschedules finished ones until ctx ends.
func (w *Worker) Run(ctx context.Context) error {
	defer close(w.done)
	var wg sync.WaitGroup
	defer wg.Wait()
	timer := time.NewTimer(0)
	defer timer.Stop()

	for {
		now := w.now()
		next := now.Add(w.rescan)
		for name, s := range w.symbols {
			// With every evaluator busy, the next finished evaluation wakes the loop.
			if s.running || len(s.rules) == 0 || w.running == evaluators {
				continue
			}
			if s.due.After(now) {
				if s.due.Before(next) {
					next = s.due
				}
				continue
			}
			s.running, s.stale = true, false
			w.running++
			needs := needsOf(s.rules)
			wg.Go(func() {
				w.evaluate(ctx, name, needs)
				w.results <- name
			})
		}
		timer.Reset(next.Sub(now))

		select {
		case <-ctx.Done():
			return nil
		case apply := <-w.inbox:
			apply()
		case name := <-w.results:
			w.running--
			s := w.symbols[name]
			s.running = false
			s.due = w.now().Add(w.rescan)
			if s.stale {
				s.due = time.Time{}
			}
			if len(s.rules) == 0 {
				delete(w.symbols, name)
			}
		case <-timer.C:
		}
	}
}

// RuleCreated schedules a daily rule's symbols at once; it subscribes to the rule.Created topic.
func (w *Worker) RuleCreated(ctx context.Context, e rule.Created) error {
	return w.enqueue(ctx, func() { w.add(e.Rule) })
}

// RuleDeleted stops evaluating a rule; it subscribes to the rule.Deleted topic.
func (w *Worker) RuleDeleted(ctx context.Context, e rule.Deleted) error {
	return w.enqueue(ctx, func() { w.remove(e.RuleID) })
}

func (w *Worker) enqueue(ctx context.Context, apply func()) error {
	select {
	case w.inbox <- apply:
		return nil
	case <-w.done:
		return errStopped
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *Worker) add(r *rule.Rule) {
	if _, ok := w.byID[r.ID]; ok || !r.Daily() {
		return
	}
	w.byID[r.ID] = r

	for _, name := range r.Symbols {
		s, ok := w.symbols[name]
		if !ok {
			s = &symbolState{}
			w.symbols[name] = s
		}
		s.rules = append(s.rules, r)
		s.due = time.Time{}
		s.stale = s.running
	}
}

// remove forgets a rule. A symbol left without rules is forgotten too, once
// its running evaluation finished, so that a symbol never runs twice at once.
func (w *Worker) remove(id int64) {
	r, ok := w.byID[id]
	if !ok {
		return
	}
	delete(w.byID, id)

	for _, name := range r.Symbols {
		s, ok := w.symbols[name]
		if !ok {
			continue
		}
		s.rules = slices.DeleteFunc(s.rules, func(x *rule.Rule) bool { return x.ID == id })
		if len(s.rules) == 0 && !s.running {
			delete(w.symbols, name)
		}
	}
}

// evaluate fetches the symbol's daily data and submits it as one step. It runs on an evaluator goroutine.
func (w *Worker) evaluate(ctx context.Context, symbol string, needs condition.Needs) {
	step, err := w.fetch(ctx, symbol, needs)
	result := "empty"
	if err == nil && (step.Cur != nil || step.News != nil) {
		result, err = "ok", w.submit(ctx, step)
	}

	var nf notFound
	switch {
	case err == nil:
	case errors.As(err, &nf) && nf.NotFound():
		result = "not_found"
		w.logger.Debug("the market has no daily data for the symbol", "symbol", symbol, "error", err)
	case ctx.Err() != nil:
		return
	default:
		result = "error"
		w.logger.Warn("daily evaluation failed; retried at the next rescan", "symbol", symbol, "error", err)
	}
	evaluations.WithLabelValues(result).Inc()
}

// fetch builds the daily step of a symbol: its last closed candle and the one
// before it, with what its rules read, and its latest news.
func (w *Worker) fetch(ctx context.Context, symbol string, needs condition.Needs) (stream.DailyStep, error) {
	step := stream.DailyStep{Symbol: symbol}

	if needs.Price || len(needs.Indicators) > 0 || len(needs.Fields) > 0 {
		candles, err := w.market.Daily(ctx, symbol)
		if err != nil {
			return step, err
		}
		if n := len(candles); n > 0 {
			series := make(map[condition.Indicator]map[time.Time]float64, len(needs.Indicators))
			for _, spec := range needs.Indicators {
				if series[spec], err = w.market.Indicator(ctx, symbol, spec); err != nil {
					return step, err
				}
			}
			fields := make(map[string]float64, len(needs.Fields))
			for _, path := range needs.Fields {
				v, ok, err := w.market.Field(ctx, symbol, path)
				if err != nil {
					return step, err
				}
				if ok {
					fields[path] = v
				}
			}

			step.At = candles[n-1].Time
			step.Cur = dailyservice.Day(candles[n-1], series, fields)
			if n > 1 {
				step.Prev = dailyservice.Day(candles[n-2], series, fields)
			}
		}
	}

	if needs.News {
		news, err := w.market.News(ctx, symbol)
		if err != nil {
			return step, err
		}
		step.News = news
	}
	return step, nil
}

// needsOf is what the daily rules of a symbol read together. Only 1day
// indicators exist on daily candles: others stay missing.
func needsOf(rules []*rule.Rule) condition.Needs {
	var all condition.Needs
	for _, r := range rules {
		n := r.Condition.Needs()
		all.Price = all.Price || n.Price
		all.News = all.News || n.News
		for _, spec := range n.Indicators {
			if spec.Interval == condition.IntervalDaily && !slices.Contains(all.Indicators, spec) {
				all.Indicators = append(all.Indicators, spec)
			}
		}
		for _, path := range n.Fields {
			if !slices.Contains(all.Fields, path) {
				all.Fields = append(all.Fields, path)
			}
		}
	}
	return all
}
