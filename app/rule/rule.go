// Package rule is the rules domain: what a trader asks the engine to watch.
package rule

import "github.com/ArmanKarapetyanG/alert-engine/app/rule/condition"

// Rule is one condition watched on each of its symbols for one user. It never changes after creation.
type Rule struct {
	ID        int64
	UserID    string
	Name      string
	Symbols   []string
	Condition *condition.Condition
}

// Daily reports whether the rule runs on daily data instead of the stream:
// it reads a 1day indicator, a fundamentals field or news.
func (r *Rule) Daily() bool {
	needs := r.Condition.Needs()
	for _, indicator := range needs.Indicators {
		if indicator.Interval == condition.IntervalDaily {
			return true
		}
	}

	return len(needs.Fields) > 0 || needs.News
}
