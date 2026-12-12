// Package service is the tick path: a state machine that turns ticks into
// alerts and rule states. It does no I/O and reads no clock; the stream event
// loop is its only caller, so it needs no locks.
package service

import (
	"fmt"
	"slices"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/app/alert"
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
	active  bool
	firing  int64
	changed bool // listed in the commit being built
}

type symbol struct {
	watches   []*watch
	hasTick   bool
	lastTime  time.Time
	lastPrice float64
}

// Engine holds the rules of each symbol and the state firing needs.
type Engine struct {
	symbols map[string]*symbol
	rules   map[int64]*rule.Rule
	dirty   map[string]struct{}
}

// New returns an engine without rules or state.
func New() *Engine {
	return &Engine{
		symbols: make(map[string]*symbol),
		rules:   make(map[int64]*rule.Rule),
		dirty:   make(map[string]struct{}),
	}
}

// Restore replaces everything with the stored rules and state. States of unknown rules are ignored.
func (e *Engine) Restore(rules []rule.Rule, state stream.State) {
	*e = *New()
	for i := range rules {
		e.AddRule(&rules[i])
	}

	for _, rs := range state.Rules {
		s, ok := e.symbols[rs.Symbol]
		if !ok {
			continue
		}
		for _, w := range s.watches {
			if w.rule.ID == rs.RuleID {
				w.active, w.firing = rs.Active, rs.Firing
			}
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
		}
	}
}

// AddRule watches a stream rule on each of its symbols. liveChanged says LiveSymbols changed.
func (e *Engine) AddRule(r *rule.Rule) (liveChanged bool) {
	if _, ok := e.rules[r.ID]; ok || r.Daily() {
		return false
	}
	e.rules[r.ID] = r

	for _, name := range r.Symbols {
		s, ok := e.symbols[name]
		if !ok {
			s = &symbol{}
			e.symbols[name] = s
		}
		if len(s.watches) == 0 && !market.IsEval(name) {
			liveChanged = true
		}
		s.watches = append(s.watches, &watch{rule: r, symbol: name})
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

	for _, name := range r.Symbols {
		s, ok := e.symbols[name]
		if !ok {
			continue
		}
		s.watches = slices.DeleteFunc(s.watches, func(w *watch) bool { return w.rule.ID == ruleID })
		if len(s.watches) == 0 && !market.IsEval(name) {
			delete(e.symbols, name)
			delete(e.dirty, name)
			liveChanged = true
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

	var commit stream.Commit
	var changed []*watch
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
			prev = values{price: s.lastPrice}
		}
		cur := values{price: t.Price}
		for _, w := range s.watches {
			holds := w.rule.Condition.Holds(prev, cur)
			if condition.Fires(w.active, holds) {
				w.firing++
				commit.Alerts = append(commit.Alerts, alert.Alert{
					UserID:      w.rule.UserID,
					RuleID:      w.rule.ID,
					Symbol:      t.Symbol,
					Firing:      w.firing,
					TriggeredAt: t.Time,
					DetectedAt:  now,
					Values:      w.rule.Condition.Observe(cur),
				})
			}
			if holds != w.active {
				w.active = holds
				if !w.changed {
					w.changed = true
					changed = append(changed, w)
				}
			}
		}

		s.hasTick, s.lastTime, s.lastPrice = true, t.Time, t.Price
		e.dirty[t.Symbol] = struct{}{}
	}

	for _, w := range changed {
		w.changed = false
		commit.Rules = append(commit.Rules, stream.RuleState{RuleID: w.rule.ID, Symbol: w.symbol, Active: w.active, Firing: w.firing})
	}

	return commit, nil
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
