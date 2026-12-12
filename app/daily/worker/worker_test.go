package worker

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/app/market"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule/condition"
	"github.com/ArmanKarapetyanG/alert-engine/app/stream"
)

var (
	rsi14 = condition.Indicator{Name: "rsi", Interval: "1day", Params: "time_period=14"}
	day   = func(d int) time.Time { return time.Date(2026, 12, d, 0, 0, 0, 0, time.UTC) }
)

type unknownSymbol struct{}

func (unknownSymbol) Error() string  { return "symbol not found" }
func (unknownSymbol) NotFound() bool { return true }

// fakeMarket knows AAPL and MARK; every call is recorded as "Method SYMBOL".
type fakeMarket struct {
	mu    sync.Mutex
	calls []string
}

func (m *fakeMarket) record(method, symbol string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, method+" "+symbol)
	if symbol != "AAPL" && symbol != "MARK" {
		return unknownSymbol{}
	}
	return nil
}

func (m *fakeMarket) Daily(_ context.Context, symbol string) ([]market.Candle, error) {
	return []market.Candle{{Time: day(9), Close: 100}, {Time: day(10), Close: 101}, {Time: day(11), Close: 102}}, m.record("Daily", symbol)
}

func (m *fakeMarket) Indicator(_ context.Context, symbol string, _ condition.Indicator) (map[time.Time]float64, error) {
	return map[time.Time]float64{day(10): 35, day(11): 25}, m.record("Indicator", symbol)
}

func (m *fakeMarket) Field(_ context.Context, symbol, path string) (float64, bool, error) {
	return 31, path == "statistics.pe", m.record("Field", symbol)
}

func (m *fakeMarket) News(_ context.Context, symbol string) ([]market.NewsItem, error) {
	return []market.NewsItem{{ID: "B", Time: day(11)}, {ID: "A", Time: day(10)}}, m.record("News", symbol)
}

func (m *fakeMarket) callsOf(symbol string) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(m.calls), func(c string) bool { return c[len(c)-len(symbol):] != symbol })
}

type ruleList []rule.Rule

func (r ruleList) All(context.Context) ([]rule.Rule, error) { return r, nil }

func newRule(t *testing.T, id int64, symbol, cond string) rule.Created {
	t.Helper()
	c, err := condition.Parse([]byte(cond))
	if err != nil {
		t.Fatal(err)
	}
	return rule.Created{Rule: &rule.Rule{ID: id, UserID: "u", Symbols: []string{symbol}, Condition: c}}
}

// describe renders a step with the values its rules may read; "-" is a missing value.
func describe(s stream.DailyStep) string {
	values := func(v condition.Values) string {
		if v == nil {
			return "none"
		}
		show := func(x float64, ok bool) string {
			if !ok {
				return "-"
			}
			return fmt.Sprint(x)
		}
		price, pok := v.Price()
		r, rok := v.Indicator(rsi14)
		pe, fok := v.Field("statistics.pe")
		return fmt.Sprintf("price=%s rsi=%s pe=%s", show(price, pok), show(r, rok), show(pe, fok))
	}
	return fmt.Sprintf("%s at=%s prev=[%s] cur=[%s] news=%d", s.Symbol, s.At.Format("01-02"), values(s.Prev), values(s.Cur), len(s.News))
}

// start runs a worker with the stored rules on a fake market and returns it with the steps it submits.
func start(t *testing.T, stored ruleList, rescan time.Duration) (*Worker, *fakeMarket, chan stream.DailyStep, context.CancelFunc, <-chan struct{}) {
	t.Helper()
	m := &fakeMarket{}
	steps := make(chan stream.DailyStep, 1000)
	w := New(m, stored, func(_ context.Context, s stream.DailyStep) error { steps <- s; return nil }, slog.New(slog.DiscardHandler))
	w.rescan = rescan
	ctx, cancel := context.WithCancel(context.Background())
	if err := w.Start(ctx); err != nil {
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	go func() { _ = w.Run(ctx); close(stopped) }()
	return w, m, steps, cancel, stopped
}

// next waits for a step of symbol and returns the steps of other symbols before it.
func next(t *testing.T, steps <-chan stream.DailyStep, symbol string) []stream.DailyStep {
	t.Helper()
	timeout := time.After(5 * time.Second)
	var others []stream.DailyStep
	for {
		select {
		case s := <-steps:
			if s.Symbol == symbol {
				return others
			}
			others = append(others, s)
		case <-timeout:
			t.Fatalf("no step of %s", symbol)
		}
	}
}

func TestWorker(t *testing.T) {
	rsiBelow30 := `{"left": {"indicator": {"name": "rsi", "interval": "1day", "time_period": 14}}, "op": "lt", "right": {"value": 30}}`
	peAbove30 := `{"left": {"field": "statistics.pe"}, "op": "gt", "right": {"value": 30}}`
	tests := []struct {
		name      string
		symbol    string
		rules     []string
		want      []string // steps of symbol
		wantCalls []string
	}{
		{"a daily rule steps on the last two closed candles", "AAPL", []string{rsiBelow30},
			[]string{"AAPL at=12-11 prev=[price=101 rsi=35 pe=-] cur=[price=102 rsi=25 pe=-] news=0"},
			[]string{"Daily AAPL", "Indicator AAPL"}},
		{"one evaluation covers two rules with different needs", "AAPL", []string{rsiBelow30, peAbove30},
			[]string{"AAPL at=12-11 prev=[price=101 rsi=35 pe=31] cur=[price=102 rsi=25 pe=31] news=0"},
			[]string{"Daily AAPL", "Indicator AAPL", "Field AAPL"}},
		{"a news rule fetches no candles", "AAPL", []string{`{"left": {"news": {}}, "op": "gt", "right": {"value": 0}}`},
			[]string{"AAPL at=01-01 prev=[none] cur=[none] news=2"},
			[]string{"News AAPL"}},
		{"a symbol the market does not know gives no step", "NOPE", []string{rsiBelow30},
			nil,
			[]string{"Daily NOPE"}},
		{"a stream rule is not evaluated", "AAPL", []string{`{"left": {"price": {}}, "op": "gt", "right": {"value": 1}}`},
			nil,
			nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stored ruleList
			for i, cond := range tt.rules {
				stored = append(stored, *newRule(t, int64(i+1), tt.symbol, cond).Rule)
			}
			w, m, steps, cancel, stopped := start(t, stored, time.Hour)

			// The marker rule is created after the stored rules are loaded: when its step
			// arrives, their evaluations have started, and stopping waits for them to finish.
			if err := w.RuleCreated(context.Background(), newRule(t, 99, "MARK", peAbove30)); err != nil {
				t.Fatal(err)
			}
			submitted := next(t, steps, "MARK")
			cancel()
			<-stopped
			close(steps)
			for s := range steps {
				submitted = append(submitted, s)
			}

			var got []string
			for _, s := range submitted {
				if s.Symbol == tt.symbol {
					got = append(got, describe(s))
				}
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("steps %q, want %q", got, tt.want)
			}
			if calls := m.callsOf(tt.symbol); !slices.Equal(calls, tt.wantCalls) {
				t.Errorf("market calls %q, want %q", calls, tt.wantCalls)
			}
		})
	}
}

func TestWorkerRuleDeleted(t *testing.T) {
	w, _, steps, cancel, stopped := start(t, nil, time.Millisecond)
	defer func() { cancel(); <-stopped }()
	ctx := context.Background()
	peAbove30 := `{"left": {"field": "statistics.pe"}, "op": "gt", "right": {"value": 30}}`

	if err := w.RuleCreated(ctx, newRule(t, 1, "AAPL", peAbove30)); err != nil {
		t.Fatal(err)
	}
	next(t, steps, "AAPL")
	next(t, steps, "AAPL") // rescanned
	if err := w.RuleDeleted(ctx, rule.Deleted{RuleID: 1}); err != nil {
		t.Fatal(err)
	}
	if err := w.RuleCreated(ctx, newRule(t, 2, "MARK", peAbove30)); err != nil {
		t.Fatal(err)
	}

	// The deletion is handled before MARK's first step; an evaluation of AAPL
	// already running at that moment may still deliver one step after it, no more.
	aapl := 0
	for marks := 0; marks < 5; {
		select {
		case s := <-steps:
			switch {
			case s.Symbol == "MARK":
				marks++
			case marks > 0:
				aapl++
			}
		case <-time.After(5 * time.Second):
			t.Fatal("MARK is not rescanned")
		}
	}
	if aapl > 1 {
		t.Errorf("AAPL stepped %d times after its rule was deleted", aapl)
	}
}
