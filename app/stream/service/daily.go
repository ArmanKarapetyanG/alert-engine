package service

import (
	"cmp"
	"slices"
	"strings"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/app/market"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule/condition"
	"github.com/ArmanKarapetyanG/alert-engine/app/stream"
)

// Daily is one step of the daily rules of a symbol: its fresh news items, each
// a step of the rules that read news, then its latest closed daily candle.
// now is only detected_at. step.News is not modified.
func (e *Engine) Daily(step stream.DailyStep, now time.Time) stream.Commit {
	s, ok := e.symbols[step.Symbol]
	if !ok || len(s.daily) == 0 {
		return stream.Commit{}
	}
	b := builder{now: now}
	cur := step.Cur
	if cur == nil {
		cur = noValues{}
	}

	var newsState *stream.NewsState
	if step.News != nil {
		items := slices.SortedFunc(slices.Values(step.News), compareNews)
		stored, seen := e.news[step.Symbol]
		mark := market.NewsItem{ID: stored.LastID, Time: stored.LastTime}

		// What was published before the symbol's news was first read is not fresh:
		// the first read only sets the mark, an empty one for a symbol without news.
		// A rule that reads news is stepped without it before each item, so it has
		// been false between two items.
		fresh := len(items) > 0 && compareNews(items[len(items)-1], mark) > 0
		if !seen || fresh {
			newest := mark
			if fresh {
				newest = items[len(items)-1]
			}
			newsState = &stream.NewsState{Symbol: step.Symbol, LastID: newest.ID, LastTime: newest.Time}
			e.news[step.Symbol] = *newsState
		}

		var readers []*watch
		for _, w := range s.daily {
			if w.rule.Condition.Needs().News {
				readers = append(readers, w)
			}
		}
		for _, item := range items {
			if !seen || item.ID == mark.ID || compareNews(item, mark) <= 0 {
				continue
			}
			b.step(readers, item.Time, step.Prev, cur)
			b.step(readers, item.Time, step.Prev, freshNews{cur})
		}
	}

	if step.Cur != nil {
		b.step(s.daily, step.At, step.Prev, step.Cur)
	}

	commit := b.finish()
	if newsState != nil {
		commit.News = []stream.NewsState{*newsState}
	}
	return commit
}

// compareNews orders news items by time, then by ID for equal times.
func compareNews(a, b market.NewsItem) int {
	return cmp.Or(a.Time.Compare(b.Time), strings.Compare(a.ID, b.ID))
}

// freshNews is a daily step at the time of one fresh news item.
type freshNews struct {
	condition.Values
}

func (freshNews) News() (float64, bool) { return 1, true }

// noValues is a step of a symbol whose rules read only news: nothing else exists.
type noValues struct{}

func (noValues) Price() (float64, bool)                        { return 0, false }
func (noValues) Indicator(condition.Indicator) (float64, bool) { return 0, false }
func (noValues) Field(string) (float64, bool)                  { return 0, false }
func (noValues) News() (float64, bool)                         { return 0, false }
