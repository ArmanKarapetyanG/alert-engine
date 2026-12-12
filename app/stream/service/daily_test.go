package service

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/app/market"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule/condition"
	"github.com/ArmanKarapetyanG/alert-engine/app/stream"
)

// dayValues is one closed daily candle: its close and the field statistics.pe.
type dayValues struct{ price, pe float64 }

func (d dayValues) Price() (float64, bool)                      { return d.price, true }
func (dayValues) Indicator(condition.Indicator) (float64, bool) { return 0, false }
func (d dayValues) Field(path string) (float64, bool)           { return d.pe, path == "statistics.pe" }
func (dayValues) News() (float64, bool)                         { return 0, false }

func TestEngineDaily(t *testing.T) {
	day := func(d int) time.Time { return time.Date(2026, 12, d, 0, 0, 0, 0, time.UTC) }
	old := market.NewsItem{ID: "Z", Time: time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)}
	first := market.NewsItem{ID: "A", Time: time.Date(2026, 12, 11, 14, 0, 0, 0, time.UTC)}
	second := market.NewsItem{ID: "B", Time: time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC)}
	candle := func(d int, prev, cur condition.Values) stream.DailyStep {
		return stream.DailyStep{Symbol: "AAPL", At: day(d), Prev: prev, Cur: cur}
	}
	news := func(cur condition.Values, items ...market.NewsItem) stream.DailyStep {
		return stream.DailyStep{Symbol: "AAPL", At: day(11), Cur: cur, News: items}
	}

	type step struct {
		step     stream.DailyStep
		restart  bool // restore a new engine from the stored commits before this step
		want     []string
		wantMark string // the news mark the commit stores, "" when it stores none
	}
	tests := []struct {
		name      string
		condition string
		steps     []step
	}{
		{"a daily rule fires on the first step where it holds, not on a repeat", `{"left": {"field": "statistics.pe"}, "op": "gt", "right": {"value": 30}}`, []step{
			{step: candle(11, dayValues{100, 25}, dayValues{101, 31}), want: []string{"1@2026-12-11T00:00:00Z map[statistics.pe:31]"}},
			{step: candle(11, dayValues{100, 25}, dayValues{101, 31})},
			{step: candle(12, dayValues{101, 31}, dayValues{102, 29})},
			{step: candle(13, dayValues{102, 29}, dayValues{103, 32}), want: []string{"2@2026-12-13T00:00:00Z map[statistics.pe:32]"}},
		}},
		{"a crossing compares with the previous candle", `{"all": [{"left": {"price": {}}, "op": "crosses_above", "right": {"value": 100}}, {"left": {"field": "statistics.pe"}, "op": "gt", "right": {"value": 0}}]}`, []step{
			{step: candle(10, nil, dayValues{101, 1})},
			{step: candle(11, dayValues{101, 1}, dayValues{102, 1})},
			{step: candle(12, dayValues{99, 1}, dayValues{101, 1}), want: []string{"1@2026-12-12T00:00:00Z map[price:101 statistics.pe:1]"}},
		}},
		{"news fires once per fresh item at the item's time", `{"left": {"news": {}}, "op": "gt", "right": {"value": 0}}`, []step{
			{step: news(nil, old), wantMark: "Z"},
			{step: news(nil, second, first, old), wantMark: "B", want: []string{
				"1@2026-12-11T14:00:00Z map[news:1]", "2@2026-12-11T15:00:00Z map[news:1]",
			}},
			{step: news(nil, second, first, old)},
		}},
		{"news combined with the latest candle", `{"all": [{"left": {"news": {}}, "op": "gt", "right": {"value": 0}}, {"left": {"price": {}}, "op": "gt", "right": {"value": 100}}]}`, []step{
			{step: news(dayValues{101, 0}, old), wantMark: "Z"},
			{step: news(dayValues{101, 0}, first, old), wantMark: "A", want: []string{"1@2026-12-11T14:00:00Z map[news:1 price:101]"}},
			{step: news(dayValues{99, 0}, second, first), wantMark: "B"},
		}},
		{"the first item of a symbol that had no news is fresh, also after a restart", `{"left": {"news": {}}, "op": "gt", "right": {"value": 0}}`, []step{
			{step: stream.DailyStep{Symbol: "AAPL", News: []market.NewsItem{}}},
			{step: news(nil, first), restart: true, wantMark: "A", want: []string{"1@2026-12-11T14:00:00Z map[news:1]"}},
		}},
		{"a restart remembers the news already seen", `{"left": {"news": {}}, "op": "gt", "right": {"value": 0}}`, []step{
			{step: news(nil, old), wantMark: "Z"},
			{step: news(nil, first, old), wantMark: "A", want: []string{"1@2026-12-11T14:00:00Z map[news:1]"}},
			{step: news(nil, first, old), restart: true},
			{step: news(nil, second, first), wantMark: "B", want: []string{"2@2026-12-11T15:00:00Z map[news:1]"}},
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cond, err := condition.Parse([]byte(tt.condition))
			if err != nil {
				t.Fatal(err)
			}
			rules := []rule.Rule{{ID: 1, UserID: "u", Symbols: []string{"AAPL"}, Condition: cond}}
			e := New()
			e.Restore(rules, stream.State{})
			var stored stream.State

			for i, s := range tt.steps {
				if s.restart {
					e = New()
					e.Restore(rules, stored)
				}

				commit := e.Daily(s.step, day(20))

				var got []string
				for _, a := range commit.Alerts {
					got = append(got, fmt.Sprintf("%d@%s %v", a.Firing, a.TriggeredAt.Format(time.RFC3339), a.Values))
				}
				if !slices.Equal(got, s.want) {
					t.Errorf("step %d: alerts %q, want %q", i, got, s.want)
				}
				mark := ""
				if len(commit.News) > 0 {
					mark = commit.News[0].LastID
				}
				if mark != s.wantMark {
					t.Errorf("step %d: news mark %q, want %q", i, mark, s.wantMark)
				}
				stored.Rules = append(stored.Rules, commit.Rules...) // Restore applies them in order: the latest wins
				stored.News = append(stored.News, commit.News...)
			}
		})
	}
}
