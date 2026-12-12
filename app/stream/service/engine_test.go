package service

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/app/market"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule/condition"
	"github.com/ArmanKarapetyanG/alert-engine/app/stream"
)

var base = time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)

func tick(symbol string, price float64, ms int) market.Tick {
	return market.Tick{Symbol: symbol, Price: price, Time: base.Add(time.Duration(ms) * time.Millisecond)}
}

// arrived makes t a feed tick that came ms after base.
func arrived(t market.Tick, ms int) market.Tick {
	t.Arrived = base.Add(time.Duration(ms) * time.Millisecond)
	return t
}

// fired is an alert as "rule/symbol/firing@ms".
func fired(ruleID int64, symbol string, firing int64, ms int) string {
	return fmt.Sprintf("%d/%s/%d@%d", ruleID, symbol, firing, ms)
}

type batch struct {
	ticks   []market.Tick
	strict  bool
	restart bool // restore a new engine from the stored state before this batch
	errAt   int  // index of the rejected tick, -1 when the batch is accepted
	want    []string
}

func TestEngineTicks(t *testing.T) {
	gt0 := `{"left": {"price": {}}, "op": "gt", "right": {"value": 0}}`
	gt10 := `{"left": {"price": {}}, "op": "gt", "right": {"value": 10}}`
	cross := `{"left": {"price": {}}, "op": "crosses_above", "right": {"value": 1.085}}`

	tests := []struct {
		name    string
		rules   map[int64][2]string // id -> symbol, condition
		batches []batch
	}{
		{
			name:  "a condition that stays true fires once at the first tick",
			rules: map[int64][2]string{1: {"EVAL:A", gt0}},
			batches: []batch{{strict: true, errAt: -1,
				ticks: []market.Tick{tick("EVAL:A", 1, 0), tick("EVAL:A", 2, 10), tick("EVAL:A", 3, 20)},
				want:  []string{fired(1, "EVAL:A", 1, 0)}}},
		},
		{
			name:  "true, false, true fires twice",
			rules: map[int64][2]string{1: {"EVAL:A", gt10}},
			batches: []batch{{strict: true, errAt: -1,
				ticks: []market.Tick{tick("EVAL:A", 11, 0), tick("EVAL:A", 9, 10), tick("EVAL:A", 12, 20)},
				want:  []string{fired(1, "EVAL:A", 1, 0), fired(1, "EVAL:A", 2, 20)}}},
		},
		{
			name:  "crosses_above fires on the tick that crosses (TASK.md example)",
			rules: map[int64][2]string{1: {"EVAL:A", cross}},
			batches: []batch{{strict: true, errAt: -1,
				ticks: []market.Tick{tick("EVAL:A", 1.0849, 120), tick("EVAL:A", 1.0852, 480)},
				want:  []string{fired(1, "EVAL:A", 1, 480)}}},
		},
		{
			name:  "a first tick already above does not cross",
			rules: map[int64][2]string{1: {"EVAL:A", cross}},
			batches: []batch{{strict: true, errAt: -1,
				ticks: []market.Tick{tick("EVAL:A", 1.09, 0), tick("EVAL:A", 1.091, 10)}}},
		},
		{
			name:  "an out-of-order tick rejects the batch and changes nothing",
			rules: map[int64][2]string{1: {"EVAL:A", cross}},
			batches: []batch{
				{strict: true, errAt: 2, ticks: []market.Tick{tick("EVAL:A", 1.0849, 100), tick("EVAL:A", 1.0852, 480), tick("EVAL:A", 1.0853, 300)}},
				{strict: true, errAt: -1, ticks: []market.Tick{tick("EVAL:A", 1.0852, 50)},
					want: nil},
				{strict: true, errAt: 0, ticks: []market.Tick{tick("EVAL:A", 1.0, 40)}},
				{strict: true, errAt: -1, ticks: []market.Tick{tick("EVAL:A", 1.08, 60), tick("EVAL:A", 1.09, 70)},
					want: []string{fired(1, "EVAL:A", 1, 70)}},
			},
		},
		{
			name:  "a restart neither repeats an alert nor loses the previous tick",
			rules: map[int64][2]string{1: {"EVAL:A", gt10}, 2: {"EVAL:B", cross}},
			batches: []batch{
				{strict: true, errAt: -1, ticks: []market.Tick{tick("EVAL:A", 11, 0), tick("EVAL:B", 1.08, 0)},
					want: []string{fired(1, "EVAL:A", 1, 0)}},
				{restart: true, strict: true, errAt: -1, ticks: []market.Tick{tick("EVAL:A", 12, 10), tick("EVAL:B", 1.09, 10)},
					want: []string{fired(2, "EVAL:B", 1, 10)}},
				{restart: true, strict: true, errAt: 0, ticks: []market.Tick{tick("EVAL:B", 1.0, 5)}},
				{restart: true, strict: true, errAt: -1, ticks: []market.Tick{tick("EVAL:A", 9, 20), tick("EVAL:A", 13, 30)},
					want: []string{fired(1, "EVAL:A", 2, 30)}},
			},
		},
		{
			name:  "a tick touches only the rules of its symbol",
			rules: map[int64][2]string{1: {"EVAL:A", gt0}, 2: {"EVAL:B", gt0}},
			batches: []batch{{strict: true, errAt: -1,
				ticks: []market.Tick{tick("EVAL:B", 1, 0), tick("EVAL:C", 1, 0)},
				want:  []string{fired(2, "EVAL:B", 1, 0)}}},
		},
		{
			name:  "equal timestamps are in order and each firing counts",
			rules: map[int64][2]string{1: {"EVAL:A", gt10}},
			batches: []batch{{strict: true, errAt: -1,
				ticks: []market.Tick{tick("EVAL:A", 11, 0), tick("EVAL:A", 9, 0), tick("EVAL:A", 12, 0)},
				want:  []string{fired(1, "EVAL:A", 1, 0), fired(1, "EVAL:A", 2, 0)}}},
		},
		{
			name:  "a feed tick is triggered when it arrived, not at the minute the feed stamps it with",
			rules: map[int64][2]string{1: {"EUR/USD", cross}},
			batches: []batch{{errAt: -1,
				ticks: []market.Tick{arrived(tick("EUR/USD", 1.0849, 0), 7300), arrived(tick("EUR/USD", 1.0852, 0), 41900)},
				want:  []string{fired(1, "EUR/USD", 1, 41900)}}},
		},
		{
			name:  "the feed skips late ticks and unwatched symbols",
			rules: map[int64][2]string{1: {"EUR/USD", gt10}},
			batches: []batch{{errAt: -1,
				ticks: []market.Tick{tick("EUR/USD", 9, 10), tick("EUR/USD", 11, 5), tick("USD/JPY", 11, 20), tick("EUR/USD", 11, 30)},
				want:  []string{fired(1, "EUR/USD", 1, 30)}}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var rules []rule.Rule
			for id, def := range tt.rules {
				c, err := condition.Parse([]byte(def[1]))
				if err != nil {
					t.Fatalf("parse %s: %v", def[1], err)
				}
				rules = append(rules, rule.Rule{ID: id, UserID: "u", Symbols: []string{def[0]}, Condition: c})
			}
			ruleStates := map[[2]any]stream.RuleState{}
			symbolStates := map[string]stream.SymbolState{}
			engine := New()
			engine.Restore(rules, stream.State{})

			for i, b := range tt.batches {
				if b.restart {
					state := stream.State{}
					for _, rs := range ruleStates {
						state.Rules = append(state.Rules, rs)
					}
					for _, ss := range symbolStates {
						state.Symbols = append(state.Symbols, ss)
					}
					engine = New()
					engine.Restore(slices.Clone(rules), state)
				}

				commit, err := engine.Ticks(b.ticks, b.strict, base)
				var tickErr *TickError
				switch {
				case b.errAt >= 0 && (!errors.As(err, &tickErr) || tickErr.Index != b.errAt):
					t.Fatalf("batch %d: error %v, want TickError at %d", i, err, b.errAt)
				case b.errAt < 0 && err != nil:
					t.Fatalf("batch %d: %v", i, err)
				}

				var got []string
				for _, a := range commit.Alerts {
					got = append(got, fired(a.RuleID, a.Symbol, a.Firing, int(a.TriggeredAt.Sub(base)/time.Millisecond)))
				}
				if !slices.Equal(got, b.want) {
					t.Fatalf("batch %d: alerts %v, want %v", i, got, b.want)
				}
				for _, rs := range commit.Rules {
					ruleStates[[2]any{rs.RuleID, rs.Symbol}] = rs
				}
				for _, ss := range engine.Flush() {
					symbolStates[ss.Symbol] = ss
				}
			}
		})
	}
}
