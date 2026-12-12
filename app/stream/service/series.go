package service

import (
	"cmp"
	"maps"
	"net/url"
	"slices"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/app/market"
	"github.com/ArmanKarapetyanG/alert-engine/app/market/indicator"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule/condition"
	"github.com/ArmanKarapetyanG/alert-engine/app/stream"
)

// maxCandles bounds the closed candles a series keeps; the oldest is dropped.
const maxCandles = 500

// series is the candles of one symbol at one interval and the indicators that rules read on them.
type series struct {
	key       stream.Series
	every     time.Duration
	open      bool // the open candle exists
	openTime  time.Time
	openPrice float64
	history   []market.Candle // closed candles, oldest first, at most maxCandles
	warming   bool            // a live series before Warm: the rules that read it wait
	specs     map[condition.Indicator]*tracked
}

// tracked is one indicator of a series and how many rules read it.
type tracked struct {
	ind    indicator.Indicator // nil when the spec cannot be computed: it has no value
	refs   int
	prev   float64 // the value before the candle the current tick closed
	prevOK bool
}

func newSeries(key stream.Series) *series {
	every, _ := condition.IntervalLength(key.Interval) // a rule names only supported intervals
	return &series{key: key, every: every, specs: make(map[condition.Indicator]*tracked)}
}

// start opens the candle of the tick at t.
func (sr *series) start(t time.Time, price float64) {
	sr.open, sr.openTime, sr.openPrice = true, t.Truncate(sr.every), price
}

// observe applies one tick: the open candle of an earlier interval closes with
// the last price seen in it. closed is false when no new candle entered the history.
func (sr *series) observe(t time.Time, price float64) (candle market.Candle, closed bool) {
	for _, tr := range sr.specs {
		tr.prev, tr.prevOK = tr.value()
	}

	bucket := t.Truncate(sr.every)
	if sr.open && !bucket.After(sr.openTime) {
		sr.openPrice = price
		return market.Candle{}, false
	}

	if sr.open {
		candle = market.Candle{Time: sr.openTime, Close: sr.openPrice}
		// A candle the API already gave in a warm-up is not added twice.
		closed = len(sr.history) == 0 || candle.Time.After(sr.history[len(sr.history)-1].Time)
	}
	if closed {
		sr.push(candle)
		for _, tr := range sr.specs {
			if tr.ind != nil {
				tr.ind.Add(candle.Close)
			}
		}
	}

	sr.start(t, price)

	return candle, closed
}

// push appends a closed candle to the history, dropping the oldest at the bound.
func (sr *series) push(c market.Candle) {
	if len(sr.history) == maxCandles {
		copy(sr.history, sr.history[1:])
		sr.history = sr.history[:maxCandles-1]
	}
	sr.history = append(sr.history, c)
}

// warm replaces the history up to the last API candle with the API's candles
// (oldest first) and keeps the candles closed here after it.
func (sr *series) warm(candles []market.Candle) {
	if len(candles) == 0 {
		return
	}
	last := candles[len(candles)-1].Time

	history := make([]market.Candle, 0, len(candles)+len(sr.history))
	history = append(history, candles...)
	for i, c := range sr.history {
		if c.Time.After(last) {
			history = append(history, sr.history[i:]...)
			break
		}
	}
	sr.history = history[max(0, len(history)-maxCandles):]

	sr.replay()
}

// replay rebuilds every indicator from the history.
func (sr *series) replay() {
	for spec, tr := range sr.specs {
		tr.ind = build(spec, sr.history)
		tr.prev, tr.prevOK = tr.value()
	}
}

// addSpec counts one more rule reading spec; a new spec is initialised from the history.
func (sr *series) addSpec(spec condition.Indicator) {
	if tr, ok := sr.specs[spec]; ok {
		tr.refs++
		return
	}
	tr := &tracked{ind: build(spec, sr.history), refs: 1}
	tr.prev, tr.prevOK = tr.value()
	sr.specs[spec] = tr
}

// removeSpec counts one rule less reading spec and reports whether the series is still read.
func (sr *series) removeSpec(spec condition.Indicator) (used bool) {
	if tr, ok := sr.specs[spec]; ok {
		if tr.refs--; tr.refs == 0 {
			delete(sr.specs, spec)
		}
	}
	return len(sr.specs) > 0
}

// value is the indicator at the current step, prev the one before the candle this tick closed.
func (sr *series) value(spec condition.Indicator, prev bool) (float64, bool) {
	tr, ok := sr.specs[spec]
	switch {
	case !ok:
		return 0, false
	case prev:
		return tr.prev, tr.prevOK
	default:
		return tr.value()
	}
}

func (tr *tracked) value() (float64, bool) {
	if tr.ind == nil {
		return 0, false
	}
	return tr.ind.Value()
}

// build returns the spec's indicator fed with the closes of history, nil when it cannot be computed.
func build(spec condition.Indicator, history []market.Candle) indicator.Indicator {
	params, err := url.ParseQuery(spec.Params)
	if err != nil {
		return nil
	}
	ind, err := indicator.New(spec.Name, params)
	if err != nil {
		return nil
	}
	for _, c := range history {
		ind.Add(c.Close)
	}
	return ind
}

// Pending returns the live series created since the previous call, sorted, each
// once: their history is fetched from the API and given to Warm.
func (e *Engine) Pending() []stream.Series {
	if len(e.pending) == 0 {
		return nil
	}
	keys := slices.SortedFunc(maps.Keys(e.pending), func(a, b stream.Series) int {
		return cmp.Or(cmp.Compare(a.Symbol, b.Symbol), cmp.Compare(a.Interval, b.Interval))
	})
	clear(e.pending)

	return keys
}

// Warm gives a live series the closed candles the API has, oldest first, and
// lets the rules that read it run; without candles the series warms up from
// ticks alone. A series no rule reads any more is ignored.
func (e *Engine) Warm(key stream.Series, candles []market.Candle) {
	if sr, ok := e.series[key]; ok {
		sr.warm(candles)
		sr.warming = false
	}
}
