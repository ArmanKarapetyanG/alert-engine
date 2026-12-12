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

func at(symbol string, price float64, sec int) market.Tick {
	return market.Tick{Symbol: symbol, Price: price, Time: base.Add(time.Duration(sec) * time.Second)}
}

// sec is a time as seconds after base.
func sec(t time.Time) int { return int(t.Sub(base) / time.Second) }

func parseRules(t *testing.T, defs map[int64][2]string) []rule.Rule {
	t.Helper()
	var rules []rule.Rule
	for id, def := range defs {
		c, err := condition.Parse([]byte(def[1]))
		if err != nil {
			t.Fatalf("parse %s: %v", def[1], err)
		}
		rules = append(rules, rule.Rule{ID: id, UserID: "u", Symbols: []string{def[0]}, Condition: c})
	}
	slices.SortFunc(rules, func(a, b rule.Rule) int { return int(a.ID - b.ID) })
	return rules
}

func candles(commit stream.Commit) []string {
	var out []string
	for _, c := range commit.Candles {
		out = append(out, fmt.Sprintf("%s %s@%d=%g", c.Symbol, c.Interval, sec(c.Time), c.Close))
	}
	return out
}

func TestCandleBuilding(t *testing.T) {
	never := func(interval string) string {
		return `{"left": {"indicator": {"name": "sma", "interval": "` + interval + `", "time_period": 1}}, "op": "gt", "right": {"value": 1e9}}`
	}
	engine := New()
	engine.Restore(parseRules(t, map[int64][2]string{
		1: {"EVAL:A", `{"any": [` + never("1min") + `, ` + never("5min") + `, ` + never("1h") + `]}`},
		2: {"EVAL:C", `{"left": {"price": {}}, "op": "gt", "right": {"value": 1e9}}`},
	}), stream.State{})

	tests := []struct {
		tick market.Tick
		want []string
	}{
		{at("EVAL:A", 10, 0), nil},
		{at("EVAL:A", 11, 20), nil},
		{at("EVAL:A", 12, 59), nil},
		{at("EVAL:A", 13, 60), []string{"EVAL:A 1min@0=12"}},
		{at("EVAL:A", 14, 290), []string{"EVAL:A 1min@60=13"}},
		{at("EVAL:A", 15, 300), []string{"EVAL:A 1min@240=14", "EVAL:A 5min@0=14"}},
		{at("EVAL:A", 16, 1000), []string{"EVAL:A 1min@300=15", "EVAL:A 5min@300=15"}},
		{at("EVAL:A", 17, 3599), []string{"EVAL:A 1min@960=16", "EVAL:A 5min@900=16"}},
		{at("EVAL:A", 18, 3600), []string{"EVAL:A 1min@3540=17", "EVAL:A 5min@3300=17", "EVAL:A 1h@0=17"}},
		{at("EVAL:C", 1, 0), nil},
		{at("EVAL:C", 2, 120), nil},
	}
	for i, tt := range tests {
		commit, err := engine.Ticks([]market.Tick{tt.tick}, true, base)
		if err != nil {
			t.Fatalf("tick %d: %v", i, err)
		}
		if got := candles(commit); !slices.Equal(got, tt.want) {
			t.Fatalf("tick %d at %ds: candles %v, want %v", i, sec(tt.tick.Time), got, tt.want)
		}
	}
}

// smaRules are an indicator crossing a level and the price above the indicator.
var smaRules = map[int64][2]string{
	1: {"EVAL:B", `{"left": {"indicator": {"name": "sma", "interval": "1min", "time_period": 2}}, "op": "crosses_above", "right": {"value": 11}}`},
	2: {"EVAL:B", `{"left": {"price": {}}, "op": "gt", "right": {"indicator": {"name": "sma", "interval": "1min", "time_period": 2}}}`},
}

// smaTicks close the 1min candles 12, 10, 13, 14: sma(2) is missing, missing, 11, 11.5, 13.5.
var smaTicks = []market.Tick{
	at("EVAL:B", 10, 0), at("EVAL:B", 12, 30), at("EVAL:B", 10, 60), at("EVAL:B", 11, 120),
	at("EVAL:B", 13, 150), at("EVAL:B", 14, 180), at("EVAL:B", 9, 240), at("EVAL:B", 15, 245),
}

// run feeds ticks one by one and restores a new engine from the committed state before tick restartAt.
func run(t *testing.T, rules []rule.Rule, ticks []market.Tick, restartAt int) []string {
	t.Helper()
	var state stream.State
	ruleStates := map[[2]any]stream.RuleState{}
	symbolStates := map[string]stream.SymbolState{}
	engine := New()
	engine.Restore(slices.Clone(rules), state)

	var alerts []string
	for i, tk := range ticks {
		if i == restartAt {
			state.Rules, state.Symbols = nil, nil
			for _, rs := range ruleStates {
				state.Rules = append(state.Rules, rs)
			}
			for _, ss := range symbolStates {
				state.Symbols = append(state.Symbols, ss)
			}
			engine = New()
			engine.Restore(slices.Clone(rules), state)
		}

		commit, err := engine.Ticks([]market.Tick{tk}, true, base)
		if err != nil {
			t.Fatalf("tick %d: %v", i, err)
		}
		for _, a := range commit.Alerts {
			alerts = append(alerts, fmt.Sprintf("%d/%d@%d %v", a.RuleID, a.Firing, sec(a.TriggeredAt), a.Values))
		}
		for _, rs := range commit.Rules {
			ruleStates[[2]any{rs.RuleID, rs.Symbol}] = rs
		}
		for _, ss := range engine.Flush() {
			symbolStates[ss.Symbol] = ss
		}
		state.Candles = append(state.Candles, commit.Candles...)
	}
	return alerts
}

func TestIndicatorRules(t *testing.T) {
	want := []string{
		"2/1@150 map[price:13 sma(1min,time_period=2):11]",
		"1/1@180 map[sma(1min,time_period=2):11.5]",
		"2/2@245 map[price:15 sma(1min,time_period=2):13.5]",
	}
	rules := parseRules(t, smaRules)

	for restartAt := -1; restartAt < len(smaTicks); restartAt++ {
		if got := run(t, rules, smaTicks, restartAt); !slices.Equal(got, want) {
			t.Fatalf("restart before tick %d: alerts %v, want %v", restartAt, got, want)
		}
	}
}

func TestWarm(t *testing.T) {
	key := stream.Series{Symbol: "AAPL", Interval: "1min"}
	spec := condition.Indicator{Name: "sma", Interval: "1min", Params: "time_period=2"}
	engine := New()
	engine.Restore(parseRules(t, map[int64][2]string{
		1: {"AAPL", `{"left": {"indicator": {"name": "sma", "interval": "1min", "time_period": 2}}, "op": "gt", "right": {"value": 0}}`},
	}), stream.State{})
	if got := engine.Pending(); !slices.Equal(got, []stream.Series{key}) {
		t.Fatalf("pending %v, want [%v]", got, key)
	}
	if got := engine.Pending(); len(got) != 0 {
		t.Fatalf("pending again %v, want none", got)
	}

	steps := []struct {
		tick        market.Tick // applied when warm is nil
		warm        []market.Candle
		wantCandles []string
		wantHistory string
		wantSMA     string
	}{
		{tick: at("AAPL", 1, 0), wantHistory: "[]", wantSMA: "none"},
		{tick: at("AAPL", 2, 60), wantCandles: []string{"AAPL 1min@0=1"}, wantHistory: "[0=1]", wantSMA: "none"},
		{tick: at("AAPL", 3, 120), wantCandles: []string{"AAPL 1min@60=2"}, wantHistory: "[0=1 60=2]", wantSMA: "1.5"},
		{tick: at("AAPL", 4, 130), wantHistory: "[0=1 60=2]", wantSMA: "1.5"},
		{warm: []market.Candle{{Time: base.Add(-time.Minute), Close: 5}, {Time: base, Close: 6}}, wantHistory: "[-60=5 0=6 60=2]", wantSMA: "4"},
		{warm: []market.Candle{{Time: base.Add(time.Minute), Close: 7}, {Time: base.Add(2 * time.Minute), Close: 8}}, wantHistory: "[60=7 120=8]", wantSMA: "7.5"},
		{tick: at("AAPL", 9, 180), wantHistory: "[60=7 120=8]", wantSMA: "7.5"},
		{tick: at("AAPL", 10, 240), wantCandles: []string{"AAPL 1min@180=9"}, wantHistory: "[60=7 120=8 180=9]", wantSMA: "8.5"},
	}
	for i, st := range steps {
		var commit stream.Commit
		if st.warm == nil {
			commit, _ = engine.Ticks([]market.Tick{st.tick}, false, base)
		} else {
			engine.Warm(key, st.warm)
			engine.Warm(stream.Series{Symbol: "AAPL", Interval: "5min"}, st.warm)
		}

		sr := engine.series[key]
		var history []string
		for _, c := range sr.history {
			history = append(history, fmt.Sprintf("%d=%g", sec(c.Time), c.Close))
		}
		sma := "none"
		if v, ok := sr.value(spec, false); ok {
			sma = fmt.Sprintf("%g", v)
		}
		if got := candles(commit); !slices.Equal(got, st.wantCandles) || fmt.Sprint(history) != st.wantHistory || sma != st.wantSMA {
			t.Fatalf("step %d: candles %v history %v sma %s, want %v %s %s", i, got, history, sma, st.wantCandles, st.wantHistory, st.wantSMA)
		}
	}
}

// A live rule is not decided before the history of its series arrived. After a
// restart the indicator has no value yet: "false" would let the rule fire again.
func TestRulesWaitForHistory(t *testing.T) {
	rules := parseRules(t, map[int64][2]string{
		1: {"EUR/USD", `{"left": {"indicator": {"name": "sma", "interval": "1min", "time_period": 2}}, "op": "gt", "right": {"value": 0}}`},
	})
	key := stream.Series{Symbol: "EUR/USD", Interval: "1min"}
	history := []market.Candle{{Time: base.Add(-2 * time.Minute), Close: 5}, {Time: base.Add(-time.Minute), Close: 6}}

	engine := New()
	engine.Restore(slices.Clone(rules), stream.State{})
	early, _ := engine.Ticks([]market.Tick{at("EUR/USD", 7, 0)}, false, base)
	engine.Warm(key, history)
	fired, _ := engine.Ticks([]market.Tick{at("EUR/USD", 7, 1)}, false, base)
	if len(early.Alerts) != 0 || len(fired.Alerts) != 1 {
		t.Fatalf("alerts before and after the history: %d and %d, want 0 and 1", len(early.Alerts), len(fired.Alerts))
	}

	stored := stream.State{Rules: fired.Rules, Symbols: engine.Flush()}
	engine = New()
	engine.Restore(slices.Clone(rules), stored)
	waiting, _ := engine.Ticks([]market.Tick{at("EUR/USD", 8, 10)}, false, base)
	engine.Warm(key, history)
	after, _ := engine.Ticks([]market.Tick{at("EUR/USD", 9, 20)}, false, base)
	if len(waiting.Rules) != 0 || len(after.Alerts) != 0 {
		t.Fatalf("after a restart: %d rule states changed before the history, %d alerts after it; want none", len(waiting.Rules), len(after.Alerts))
	}

	engine = New()
	engine.Restore(slices.Clone(rules), stream.State{})
	engine.Warm(key, nil)
	if _, ok := engine.series[key].value(condition.Indicator{Name: "sma", Interval: "1min", Params: "time_period=2"}, false); ok || engine.series[key].warming {
		t.Fatal("a series without history must run on ticks alone, without a value yet")
	}
}
