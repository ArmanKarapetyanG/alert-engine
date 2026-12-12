// Package service is the rule engine: a state machine that turns ticks and
// daily steps into alerts and rule states. It does no I/O and reads no clock;
// the stream event loop is its only caller, so it needs no locks.
package service

import (
	"fmt"
	"slices"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/app/market"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule/condition"
	"github.com/ArmanKarapetyanG/alert-engine/app/stream"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/httpx"
)

// maxSymbols bounds the symbols with state; a strict tick of a new symbol beyond it is rejected.
const maxSymbols = 100000

// TickError rejects a strict batch: the tick at Index cannot be applied, and nothing of the batch was.
type TickError struct {
	Index  int
	Reason string
}

func (e *TickError) Error() string {
	return fmt.Sprintf("ticks[%d]: %s", e.Index, e.Reason)
}

type watch struct {
	rule    *rule.Rule
	symbol  string
	series  []*series // the candles its indicators read; none for a daily rule
	active  bool
	firing  int64
	changed bool // listed in the commit being built
}

type symbol struct {
	watches   []*watch  // stream rules: evaluated on every tick
	daily     []*watch  // daily rules: evaluated on every daily step
	series    []*series // candles of the intervals its stream rules' indicators read
	hasTick   bool
	lastTime  time.Time
	lastPrice float64
}

// Engine holds the rules of each symbol and the state firing needs.
type Engine struct {
	symbols map[string]*symbol
	rules   map[int64]*rule.Rule
	dirty   map[string]struct{}
	news    map[string]stream.NewsState // the newest news item seen per symbol; only symbols with rules
	series  map[stream.Series]*series   // one per (symbol, interval) a watched stream rule reads: bounded by the rules
	pending map[stream.Series]struct{}  // live series not yet returned by Pending: a subset of series
}

// New returns an engine without rules or state.
func New() *Engine {
	return &Engine{
		symbols: make(map[string]*symbol),
		rules:   make(map[int64]*rule.Rule),
		dirty:   make(map[string]struct{}),
		news:    make(map[string]stream.NewsState),
		series:  make(map[stream.Series]*series),
		pending: make(map[stream.Series]struct{}),
	}
}

// Restore replaces everything with the stored rules and state. States of unknown rules are ignored.
func (e *Engine) Restore(rules []rule.Rule, state stream.State) {
	*e = *New()
	for i := range rules {
		e.AddRule(&rules[i])
	}

	type key struct {
		ruleID int64
		symbol string
	}
	watches := make(map[key]*watch)
	for name, s := range e.symbols {
		for _, w := range s.watches {
			watches[key{w.rule.ID, name}] = w
		}
		for _, w := range s.daily {
			watches[key{w.rule.ID, name}] = w
		}
	}
	for _, rs := range state.Rules {
		if w, ok := watches[key{rs.RuleID, rs.Symbol}]; ok {
			w.active, w.firing = rs.Active, rs.Firing
		}
	}

	for _, n := range state.News {
		if _, ok := e.symbols[n.Symbol]; ok {
			e.news[n.Symbol] = n
		}
	}

	for _, ss := range state.Symbols {
		s, ok := e.symbols[ss.Symbol]
		if !ok && market.IsEval(ss.Symbol) && len(e.symbols) < maxSymbols {
			s = &symbol{}
			e.symbols[ss.Symbol] = s
		}
		if s != nil {
			s.hasTick, s.lastTime, s.lastPrice = true, ss.LastTime, ss.LastPrice
			for _, sr := range s.series {
				sr.start(ss.LastTime, ss.LastPrice)
			}
		}
	}

	for _, c := range state.Candles {
		if sr, ok := e.series[c.Series]; ok {
			sr.push(market.Candle{Time: c.Time, Close: c.Close})
		}
	}
	for _, sr := range e.series {
		sr.replay()
	}
}

// AddRule watches a rule on each of its symbols: a stream rule on their ticks,
// a daily rule on their daily steps. liveChanged says LiveSymbols changed.
func (e *Engine) AddRule(r *rule.Rule) (liveChanged bool) {
	if _, ok := e.rules[r.ID]; ok {
		return false
	}
	e.rules[r.ID] = r

	daily := r.Daily()
	specs := r.Condition.Needs().Indicators
	for _, name := range r.Symbols {
		s, ok := e.symbols[name]
		if !ok {
			s = &symbol{}
			e.symbols[name] = s
		}
		w := &watch{rule: r, symbol: name}
		if daily {
			s.daily = append(s.daily, w)
			continue
		}
		if len(s.watches) == 0 && !market.IsEval(name) {
			liveChanged = true
		}
		s.watches = append(s.watches, w)

		for _, spec := range specs {
			key := stream.Series{Symbol: name, Interval: spec.Interval}
			sr, ok := e.series[key]
			if !ok {
				sr = newSeries(key)
				if s.hasTick {
					sr.start(s.lastTime, s.lastPrice)
				}
				e.series[key] = sr
				s.series = append(s.series, sr)
				if !market.IsEval(name) {
					sr.warming = true
					e.pending[key] = struct{}{}
				}
			}
			sr.addSpec(spec)
			w.series = append(w.series, sr)
		}
	}

	return liveChanged
}

// RemoveRule stops watching a rule. A non-EVAL symbol without watches loses its state.
func (e *Engine) RemoveRule(ruleID int64) (liveChanged bool) {
	r, ok := e.rules[ruleID]
	if !ok {
		return false
	}
	delete(e.rules, ruleID)

	var specs []condition.Indicator
	if !r.Daily() {
		specs = r.Condition.Needs().Indicators
	}
	for _, name := range r.Symbols {
		s, ok := e.symbols[name]
		if !ok {
			continue
		}
		for _, spec := range specs {
			key := stream.Series{Symbol: name, Interval: spec.Interval}
			if sr, ok := e.series[key]; ok && !sr.removeSpec(spec) {
				delete(e.series, key)
				delete(e.pending, key)
				s.series = slices.DeleteFunc(s.series, func(x *series) bool { return x == sr })
			}
		}
		streamed := len(s.watches)
		s.watches = slices.DeleteFunc(s.watches, func(w *watch) bool { return w.rule.ID == ruleID })
		s.daily = slices.DeleteFunc(s.daily, func(w *watch) bool { return w.rule.ID == ruleID })
		if market.IsEval(name) {
			continue
		}
		if streamed > 0 && len(s.watches) == 0 {
			liveChanged = true
		}
		if len(s.watches) == 0 && len(s.daily) == 0 {
			delete(e.symbols, name)
			delete(e.dirty, name)
			delete(e.news, name)
		}
	}

	return liveChanged
}

// LiveSymbols returns the sorted non-EVAL symbols that have at least one watch: what the feed subscribes to.
func (e *Engine) LiveSymbols() []string {
	live := make([]string, 0, len(e.symbols))
	for name, s := range e.symbols {
		if len(s.watches) > 0 && !market.IsEval(name) {
			live = append(live, name)
		}
	}
	slices.Sort(live)

	return live
}

// Ticks is the one tick path, for the feed and for POST /eval/ticks alike. strict
// rejects the whole batch on an out-of-order tick and creates state for unseen
// symbols; otherwise late ticks and unwatched symbols are skipped. now is only detected_at.
func (e *Engine) Ticks(ticks []market.Tick, strict bool, now time.Time) (stream.Commit, error) {
	if strict {
		last := make(map[string]time.Time)
		added := 0
		for i, t := range ticks {
			prev, seen := last[t.Symbol]
			if !seen {
				s, ok := e.symbols[t.Symbol]
				switch {
				case ok && s.hasTick:
					prev, seen = s.lastTime, true
				case !ok:
					added++
					if len(e.symbols)+added > maxSymbols {
						return stream.Commit{}, &TickError{Index: i, Reason: fmt.Sprintf("%s is a new symbol and the engine already keeps state for %d symbols", t.Symbol, maxSymbols)}
					}
				}
			}
			if seen && t.Time.Before(prev) {
				return stream.Commit{}, &TickError{Index: i, Reason: fmt.Sprintf("%s timestamp %s is before the previous tick %s", t.Symbol, httpx.FormatTime(t.Time), httpx.FormatTime(prev))}
			}
			last[t.Symbol] = t.Time
		}
	}

	b := builder{now: now}
	for _, t := range ticks {
		s, ok := e.symbols[t.Symbol]
		if !ok && strict {
			s = &symbol{}
			e.symbols[t.Symbol] = s
		}
		if s == nil || (!strict && (len(s.watches) == 0 || (s.hasTick && t.Time.Before(s.lastTime)))) {
			continue
		}

		var prev condition.Values
		if s.hasTick {
			prev = values{price: s.lastPrice, series: s.series, prev: true}
		}
		for _, sr := range s.series {
			if c, closed := sr.observe(t.Time, t.Price); closed {
				b.commit.Candles = append(b.commit.Candles, stream.Candle{Series: sr.key, Time: c.Time, Close: c.Close})
			}
		}
		cur := values{price: t.Price, series: s.series}
		b.step(s.watches, t.Moment(), prev, cur)

		s.hasTick, s.lastTime, s.lastPrice = true, t.Time, t.Price
		e.dirty[t.Symbol] = struct{}{}
	}

	return b.finish(), nil
}

// Flush returns the states of the symbols changed since the last Flush.
func (e *Engine) Flush() []stream.SymbolState {
	states := make([]stream.SymbolState, 0, len(e.dirty))
	for name := range e.dirty {
		if s, ok := e.symbols[name]; ok && s.hasTick {
			states = append(states, stream.SymbolState{Symbol: name, LastTime: s.lastTime, LastPrice: s.lastPrice})
		}
	}
	clear(e.dirty)

	return states
}
