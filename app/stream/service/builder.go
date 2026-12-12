package service

import (
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/app/alert"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule/condition"
	"github.com/ArmanKarapetyanG/alert-engine/app/stream"
)

// builder collects what the steps of one event changed.
type builder struct {
	now     time.Time // detected_at of the alerts
	commit  stream.Commit
	changed []*watch
}

// step evaluates watches at one step of their symbol: at is the time of the tick,
// candle or news item, prev the previous step, nil when there was none.
func (b *builder) step(watches []*watch, at time.Time, prev, cur condition.Values) {
	for _, w := range watches {
		if w.waits() {
			continue
		}
		holds := w.rule.Condition.Holds(prev, cur)
		if condition.Fires(w.active, holds) {
			w.firing++
			b.commit.Alerts = append(b.commit.Alerts, alert.Alert{
				UserID:      w.rule.UserID,
				RuleID:      w.rule.ID,
				Symbol:      w.symbol,
				Firing:      w.firing,
				TriggeredAt: at,
				DetectedAt:  b.now,
				Values:      w.rule.Condition.Observe(cur),
			})
		}
		if holds != w.active {
			w.active = holds
			if !w.changed {
				w.changed = true
				b.changed = append(b.changed, w)
			}
		}
	}
}

// waits says the rule cannot be decided yet: a live series it reads still waits
// for its history. Deciding "false" meanwhile would let a rule that had fired
// before a restart fire again once the history arrives.
func (w *watch) waits() bool {
	for _, sr := range w.series {
		if sr.warming {
			return true
		}
	}
	return false
}

// finish returns the commit with the state of every watch the steps changed.
func (b *builder) finish() stream.Commit {
	for _, w := range b.changed {
		w.changed = false
		b.commit.Rules = append(b.commit.Rules, stream.RuleState{RuleID: w.rule.ID, Symbol: w.symbol, Active: w.active, Firing: w.firing})
	}

	return b.commit
}
