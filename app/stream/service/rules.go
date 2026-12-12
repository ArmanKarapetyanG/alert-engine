package service

import (
	"slices"

	"github.com/ArmanKarapetyanG/alert-engine/app/market"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule/condition"
	"github.com/ArmanKarapetyanG/alert-engine/app/stream"
)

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

// RemoveRule stops watching a rule and forgets the state only that rule kept
// alive: the candles of a series nothing reads any more, the news mark of a
// symbol without a news rule, the last tick of a live symbol without a stream
// rule. The caller deletes what is returned, so a later rule on the symbol
// starts clean. liveChanged says LiveSymbols changed.
func (e *Engine) RemoveRule(ruleID int64) (forgotten stream.Forgotten, liveChanged bool) {
	r, ok := e.rules[ruleID]
	if !ok {
		return forgotten, false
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
				forgotten.Series = append(forgotten.Series, key)
			}
		}
		streamed := len(s.watches)
		s.watches = slices.DeleteFunc(s.watches, func(w *watch) bool { return w.rule.ID == ruleID })
		s.daily = slices.DeleteFunc(s.daily, func(w *watch) bool { return w.rule.ID == ruleID })

		if _, marked := e.news[name]; marked && !slices.ContainsFunc(s.daily, readsNews) {
			delete(e.news, name)
			forgotten.News = append(forgotten.News, name)
		}
		// An EVAL symbol keeps its last tick: its ticks arrive whether or not a rule watches it.
		if market.IsEval(name) {
			continue
		}
		if streamed > 0 && len(s.watches) == 0 {
			liveChanged = true
			s.hasTick = false
			delete(e.dirty, name)
			forgotten.Ticks = append(forgotten.Ticks, name)
		}
		if len(s.watches) == 0 && len(s.daily) == 0 {
			delete(e.symbols, name)
		}
	}

	return forgotten, liveChanged
}

// readsNews reports that the watch's rule has a news operand.
func readsNews(w *watch) bool {
	return w.rule.Condition.Needs().News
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
