package worker

import (
	"context"
	"errors"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/ArmanKarapetyanG/alert-engine/app/market"
	"github.com/ArmanKarapetyanG/alert-engine/app/stream"
)

const (
	// maxWarmups bounds the history fetches in flight; the rest wait in the queue.
	maxWarmups      = 8
	warmRetryDelay  = 30 * time.Second
	maxWarmAttempts = 5
)

var warmupsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "alertd_stream_warmups_total", Help: "History fetches of live series, by result.",
}, []string{"result"})

// History gives the closed candles of a live series, oldest first: the market client.
type History interface {
	Candles(ctx context.Context, symbol, interval string) ([]market.Candle, error)
}

// notFound is implemented by errors that say the API has no such symbol: retrying cannot help.
type notFound interface {
	NotFound() bool
}

// warmed is the result of one fetch, sent back to the loop goroutine.
type warmed struct {
	series  stream.Series
	candles []market.Candle
	err     error
}

// warmUp queues the series the engine newly needs and starts fetches up to maxWarmups.
// Pending returns each series once, so the queue holds at most the series the rules
// need (again after a reload, which starts the engine over).
func (l *Loop) warmUp(ctx context.Context) {
	pending := l.engine.Pending()
	if l.history == nil {
		for _, series := range pending {
			l.engine.Warm(series, nil)
		}
		return
	}
	l.warmQueue = append(l.warmQueue, pending...)

	for l.warming < maxWarmups && len(l.warmQueue) > 0 {
		series := l.warmQueue[0]
		l.warmQueue = l.warmQueue[1:]
		l.warming++
		l.workers.Go(func() { l.fetch(ctx, series) })
	}
}

// fetch runs in its own goroutine. Its one send never blocks: the channel has room
// for maxWarmups results and no more fetches than that run before the loop receives.
func (l *Loop) fetch(ctx context.Context, series stream.Series) {
	var nf notFound
	result := warmed{series: series}
	for attempt := 1; ; attempt++ {
		result.candles, result.err = l.history.Candles(ctx, series.Symbol, series.Interval)
		if result.err == nil || attempt == maxWarmAttempts || (errors.As(result.err, &nf) && nf.NotFound()) {
			break
		}
		warmupsTotal.WithLabelValues("retry").Inc()

		select {
		case <-time.After(l.retryDelay):
		case <-ctx.Done():
		}
		if ctx.Err() != nil {
			result.err = ctx.Err()
			break
		}
	}
	l.warmed <- result
}

// applyWarm hands fetched history to the engine, none after a failure: either
// way the rules of the series run from now on. It runs on the loop goroutine.
func (l *Loop) applyWarm(ctx context.Context, w warmed) {
	l.warming--

	var nf notFound
	switch {
	case w.err == nil:
		warmupsTotal.WithLabelValues("ok").Inc()
	case ctx.Err() != nil:
		return
	case errors.As(w.err, &nf) && nf.NotFound():
		warmupsTotal.WithLabelValues("not_found").Inc()
		l.logger.Warn("no history for a live series", "symbol", w.series.Symbol, "interval", w.series.Interval, "error", w.err)
	default:
		warmupsTotal.WithLabelValues("failed").Inc()
		l.logger.Warn("history fetch failed, the series warms up from ticks", "symbol", w.series.Symbol, "interval", w.series.Interval, "attempts", maxWarmAttempts, "error", w.err)
	}
	l.engine.Warm(w.series, w.candles)
}
