package service

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/app/market"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule"
	"github.com/ArmanKarapetyanG/alert-engine/app/stream"
)

// stored is the state as the repository keeps it between restarts.
type stored struct {
	symbols map[string]stream.SymbolState
	news    map[string]stream.NewsState
	candles []stream.Candle
}

func (m *stored) save(c stream.Commit) {
	for _, name := range c.Forgotten.Ticks {
		delete(m.symbols, name)
	}
	for _, name := range c.Forgotten.News {
		delete(m.news, name)
	}
	m.candles = slices.DeleteFunc(m.candles, func(k stream.Candle) bool { return slices.Contains(c.Forgotten.Series, k.Series) })

	for _, s := range c.Symbols {
		m.symbols[s.Symbol] = s
	}
	for _, n := range c.News {
		m.news[n.Symbol] = n
	}
	m.candles = append(m.candles, c.Candles...)
}

func (m *stored) state() stream.State {
	state := stream.State{Candles: m.candles}
	for _, s := range m.symbols {
		state.Symbols = append(state.Symbols, s)
	}
	for _, n := range m.news {
		state.News = append(state.News, n)
	}
	return state
}

// Rule 1 is deleted and rule 2 created on the same symbol. Rule 2 must start as
// on a symbol the engine has never seen (TASK.md: no previous tick is no
// crossing, an indicator without enough candles compares false, news fires once
// per fresh item), and a restart in between must change nothing.
func TestRemoveRuleForgets(t *testing.T) {
	cross := `{"left": {"price": {}}, "op": "crosses_above", "right": {"value": 1.085}}`
	field := `{"left": {"field": "statistics.pe"}, "op": "gt", "right": {"value": 30}}`
	news := `{"left": {"news": {}}, "op": "gt", "right": {"value": 0}}`
	sma := `{"left": {"indicator": {"name": "sma", "interval": "1min", "time_period": 2}}, "op": "gt", "right": {"value": 0}}`
	old := market.NewsItem{ID: "Z", Time: base.Add(-48 * time.Hour)}
	fresh := market.NewsItem{ID: "A", Time: base.Add(-time.Hour)}

	type act func(t *testing.T, e *Engine) stream.Commit
	ticks := func(strict bool, batch ...market.Tick) act {
		return func(t *testing.T, e *Engine) stream.Commit {
			commit, err := e.Ticks(batch, strict, base)
			if err != nil {
				t.Fatal(err)
			}
			commit.Symbols = e.Flush()
			return commit
		}
	}
	newsStep := func(items ...market.NewsItem) act {
		return func(_ *testing.T, e *Engine) stream.Commit {
			return e.Daily(stream.DailyStep{Symbol: "AAPL", At: base, News: items}, base)
		}
	}

	tests := []struct {
		name   string
		rules  map[int64][2]string // id -> symbol, condition; rule 1 is the one deleted
		before act
		want   stream.Forgotten
		added  [2]string // rule 2: symbol, condition
		after  act
		alerts []string // "rule/symbol" of the alerts of after
	}{
		{
			name:   "a live symbol forgets its last tick with its last stream rule",
			rules:  map[int64][2]string{1: {"EUR/USD", cross}},
			before: ticks(false, tick("EUR/USD", 1.08, 0)),
			want:   stream.Forgotten{Ticks: []string{"EUR/USD"}},
			added:  [2]string{"EUR/USD", cross},
			after:  ticks(false, tick("EUR/USD", 1.09, 1000)),
		},
		{
			name:   "also when a daily rule still lists the symbol",
			rules:  map[int64][2]string{1: {"EUR/USD", cross}, 3: {"EUR/USD", field}},
			before: ticks(false, tick("EUR/USD", 1.08, 0)),
			want:   stream.Forgotten{Ticks: []string{"EUR/USD"}},
			added:  [2]string{"EUR/USD", cross},
			after:  ticks(false, tick("EUR/USD", 1.09, 1000)),
		},
		{
			name:   "an EVAL symbol keeps its last tick: its ticks arrive without a rule too",
			rules:  map[int64][2]string{1: {"EVAL:A", cross}},
			before: ticks(true, tick("EVAL:A", 1.08, 0)),
			added:  [2]string{"EVAL:A", cross},
			after:  ticks(true, tick("EVAL:A", 1.09, 1000)),
			alerts: []string{"2/EVAL:A"},
		},
		{
			name:   "the candles of a series go with its last reader",
			rules:  map[int64][2]string{1: {"EVAL:A", sma}},
			before: ticks(true, at("EVAL:A", 1, 0), at("EVAL:A", 2, 60), at("EVAL:A", 3, 120)),
			want:   stream.Forgotten{Series: []stream.Series{{Symbol: "EVAL:A", Interval: "1min"}}},
			added:  [2]string{"EVAL:A", sma},
			after:  ticks(true, at("EVAL:A", 4, 180)),
		},
		{
			name:   "the news mark goes with the last news rule",
			rules:  map[int64][2]string{1: {"AAPL", news}, 3: {"AAPL", field}},
			before: newsStep(old),
			want:   stream.Forgotten{News: []string{"AAPL"}},
			added:  [2]string{"AAPL", news},
			after:  newsStep(fresh, old),
		},
	}

	for _, tt := range tests {
		for _, restart := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/restart=%t", tt.name, restart), func(t *testing.T) {
				db := &stored{symbols: map[string]stream.SymbolState{}, news: map[string]stream.NewsState{}}
				engine := New()
				engine.Restore(parseRules(t, tt.rules), stream.State{})
				db.save(tt.before(t, engine))

				forgotten, _ := engine.RemoveRule(1)
				db.save(stream.Commit{Forgotten: forgotten})

				if !reflect.DeepEqual(forgotten, tt.want) {
					t.Fatalf("RemoveRule forgot %+v, want %+v", forgotten, tt.want)
				}

				left := map[int64][2]string{2: tt.added}
				for id, def := range tt.rules {
					if id != 1 {
						left[id] = def
					}
				}
				rules := parseRules(t, left)
				if restart {
					engine = New()
					db.save(stream.Commit{Forgotten: engine.Restore(rules, db.state())})
				} else {
					engine.AddRule(&rules[slices.IndexFunc(rules, func(r rule.Rule) bool { return r.ID == 2 })])
				}
				commit := tt.after(t, engine)

				var got []string
				for _, a := range commit.Alerts {
					got = append(got, fmt.Sprintf("%d/%s", a.RuleID, a.Symbol))
				}
				if !slices.Equal(got, tt.alerts) {
					t.Fatalf("alerts of the new rule %v, want %v", got, tt.alerts)
				}
			})
		}
	}
}

// A deletion whose event was lost in a crash leaves stored state behind:
// Restore does not apply it and names it, so the loop deletes it.
func TestRestoreForgets(t *testing.T) {
	rules := parseRules(t, map[int64][2]string{
		3: {"EUR/USD", `{"left": {"field": "statistics.pe"}, "op": "gt", "right": {"value": 30}}`},
		4: {"EVAL:B", `{"left": {"price": {}}, "op": "crosses_above", "right": {"value": 1.085}}`},
	})
	candle := func(symbol, interval string, sec int) stream.Candle {
		return stream.Candle{Series: stream.Series{Symbol: symbol, Interval: interval}, Time: base.Add(time.Duration(sec) * time.Second), Close: 1}
	}
	state := stream.State{
		Symbols: []stream.SymbolState{
			{Symbol: "EUR/USD", LastTime: base, LastPrice: 1.08}, // only a daily rule is left
			{Symbol: "GBP/USD", LastTime: base, LastPrice: 1.27}, // no rule at all
			{Symbol: "EVAL:B", LastTime: base, LastPrice: 1.08},
			{Symbol: "EVAL:Z", LastTime: base, LastPrice: 5}, // no rule, but an EVAL symbol keeps its clock
		},
		News:    []stream.NewsState{{Symbol: "AAPL", LastID: "Z"}, {Symbol: "EUR/USD", LastID: "Y"}},
		Candles: []stream.Candle{candle("EVAL:B", "1min", 0), candle("EVAL:B", "1min", 60), candle("EVAL:Q", "5min", 0)},
	}
	want := stream.Forgotten{
		Ticks:  []string{"EUR/USD", "GBP/USD"},
		News:   []string{"AAPL", "EUR/USD"},
		Series: []stream.Series{{Symbol: "EVAL:B", Interval: "1min"}, {Symbol: "EVAL:Q", Interval: "5min"}},
	}
	engine := New()

	got := engine.Restore(rules, state)

	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Restore forgot %+v, want %+v", got, want)
	}
	commit, err := engine.Ticks([]market.Tick{tick("EVAL:B", 1.09, 1000), tick("EVAL:Z", 4, -1000)}, true, base)
	var tickErr *TickError
	if !errors.As(err, &tickErr) || tickErr.Index != 1 {
		t.Fatalf("a tick of EVAL:Z before its stored one: error %v (alerts %v), want it rejected at index 1", err, commit.Alerts)
	}
}
