package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/app/alert"
	"github.com/ArmanKarapetyanG/alert-engine/app/market"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule/condition"
	"github.com/ArmanKarapetyanG/alert-engine/app/stream"
	"github.com/ArmanKarapetyanG/alert-engine/app/stream/service"
)

type memStore struct {
	mu        sync.Mutex
	fail      bool
	alerts    []alert.Alert
	state     stream.State
	forgotten stream.Forgotten // of the last commit
}

func (s *memStore) Load(context.Context) (stream.State, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state, nil
}

func (s *memStore) Save(_ context.Context, c stream.Commit) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail {
		s.fail = false
		return errors.New("connection refused")
	}
	s.alerts = append(s.alerts, c.Alerts...)
	s.state.Rules = append(s.state.Rules, c.Rules...)
	s.state.Symbols = append(s.state.Symbols, c.Symbols...)
	s.forgotten = c.Forgotten
	return nil
}

func (s *memStore) Prune(context.Context) error { return nil }

func (s *memStore) alertCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.alerts)
}

type ruleList []rule.Rule

func (r ruleList) All(context.Context) ([]rule.Rule, error) {
	return append([]rule.Rule(nil), r...), nil
}

func TestLoopSubmit(t *testing.T) {
	c, err := condition.Parse([]byte(`{"left": {"price": {}}, "op": "gt", "right": {"value": 10}}`))
	if err != nil {
		t.Fatal(err)
	}
	store := &memStore{}
	loop := New(service.New(), store, ruleList{{ID: 1, UserID: "u", Symbols: []string{"EVAL:A"}, Condition: c}}, nil, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx, cancel := context.WithCancel(context.Background())
	if err := loop.Start(ctx); err != nil {
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	go func() { _ = loop.Run(ctx); close(stopped) }()
	at := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)
	ticks := []market.Tick{{Symbol: "EVAL:A", Price: 9, Time: at}, {Symbol: "EVAL:A", Price: 11, Time: at.Add(time.Second)}}

	steps := []struct {
		name       string
		fail       bool
		wantErr    bool
		wantAlerts int
	}{
		{name: "a failing save returns the error and keeps nothing", fail: true, wantErr: true, wantAlerts: 0},
		{name: "the same batch again fires once after the reload", wantAlerts: 1},
		{name: "the batch a third time is out of order", wantErr: true, wantAlerts: 1},
	}
	for _, step := range steps {
		store.mu.Lock()
		store.fail = step.fail
		store.mu.Unlock()

		err := loop.Submit(ctx, ticks)

		store.mu.Lock()
		got := len(store.alerts)
		store.mu.Unlock()
		if (err != nil) != step.wantErr || got != step.wantAlerts {
			t.Fatalf("%s: error %v, %d alerts stored; want error %v, %d alerts", step.name, err, got, step.wantErr, step.wantAlerts)
		}
	}

	cancel()
	<-stopped
	if err := loop.Submit(context.Background(), ticks); !errors.Is(err, errStopped) {
		t.Fatalf("submit after stop: %v, want %v", err, errStopped)
	}
}

// What the engine forgets with a deleted rule reaches the store before the deletion is answered.
func TestLoopRuleDeleted(t *testing.T) {
	c, err := condition.Parse([]byte(`{"left": {"indicator": {"name": "sma", "interval": "1min", "time_period": 2}}, "op": "gt", "right": {"value": 0}}`))
	if err != nil {
		t.Fatal(err)
	}
	store := &memStore{}
	loop := New(service.New(), store, ruleList{{ID: 1, UserID: "u", Symbols: []string{"EVAL:A"}, Condition: c}}, nil, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := loop.Start(ctx); err != nil {
		t.Fatal(err)
	}
	go func() { _ = loop.Run(ctx) }()

	err = loop.RuleDeleted(ctx, rule.Deleted{RuleID: 1})

	store.mu.Lock()
	got := store.forgotten
	store.mu.Unlock()
	want := stream.Forgotten{Series: []stream.Series{{Symbol: "EVAL:A", Interval: "1min"}}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("RuleDeleted: error %v, the store was told to forget %+v, want %+v", err, got, want)
	}
}

// A feed tick is detected after it arrived: detected_at is never before triggered_at.
func TestLoopDetectsAfterArrival(t *testing.T) {
	c, err := condition.Parse([]byte(`{"left": {"price": {}}, "op": "gt", "right": {"value": 0}}`))
	if err != nil {
		t.Fatal(err)
	}
	symbols := make([]string, 100)
	for i := range symbols {
		symbols[i] = fmt.Sprintf("LIVE/%03d", i)
	}
	feed := make(chan market.Tick)
	store := &memStore{}
	loop := New(service.New(), store, ruleList{{ID: 1, UserID: "u", Symbols: symbols, Condition: c}}, nil, feed, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := loop.Start(ctx); err != nil {
		t.Fatal(err)
	}
	go func() { _ = loop.Run(ctx) }()

	for _, symbol := range symbols {
		arrived := time.Now().UTC()
		feed <- market.Tick{Symbol: symbol, Price: 1, Time: arrived.Truncate(time.Minute), Arrived: arrived}
	}
	for range 2000 {
		if store.alertCount() == len(symbols) {
			break
		}
		time.Sleep(time.Millisecond)
	}

	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.alerts) != len(symbols) {
		t.Fatalf("%d alerts stored, want %d", len(store.alerts), len(symbols))
	}
	for _, a := range store.alerts {
		if a.DetectedAt.Before(a.TriggeredAt) {
			t.Fatalf("%s: detected_at %s is before triggered_at %s", a.Symbol, a.DetectedAt.Format(time.RFC3339Nano), a.TriggeredAt.Format(time.RFC3339Nano))
		}
	}
}

type missing struct{}

func (missing) Error() string  { return "twelve data: 400 symbol not found" }
func (missing) NotFound() bool { return true }

// history answers with errs[i] on call i, then with three closed 1min candles.
type history struct {
	mu    sync.Mutex
	errs  []error
	calls int
}

func (h *history) Candles(_ context.Context, symbol, interval string) ([]market.Candle, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.calls++
	if h.calls <= len(h.errs) {
		return nil, h.errs[h.calls-1]
	}
	if symbol != "BTC/USD" || interval != "1min" {
		return nil, missing{}
	}
	at := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	return []market.Candle{{Time: at, Close: 10}, {Time: at.Add(time.Minute), Close: 11}, {Time: at.Add(2 * time.Minute), Close: 12}}, nil
}

func (h *history) callCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.calls
}

func TestLoopWarmUp(t *testing.T) {
	// SMA(3) of the closes 10, 11, 12 is 11: the rule holds on the first tick once warmed up.
	c, err := condition.Parse([]byte(`{"left": {"indicator": {"name": "sma", "interval": "1min", "time_period": 3}}, "op": "gt", "right": {"value": 10.5}}`))
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name       string
		errs       []error
		wantCalls  int
		wantAlerts int
	}{
		{"the history warms the indicator up", nil, 1, 1},
		{"a failed fetch is retried", []error{errors.New("connection reset")}, 2, 1},
		{"an unknown symbol is not retried", []error{missing{}}, 1, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := &history{errs: tt.errs}
			store := &memStore{}
			rules := ruleList{{ID: 1, UserID: "u", Symbols: []string{"BTC/USD"}, Condition: c}}
			loop := New(service.New(), store, rules, h, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
			loop.retryDelay = time.Millisecond
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if err := loop.Start(ctx); err != nil {
				t.Fatal(err)
			}
			go func() { _ = loop.Run(ctx) }()

			// Ticks a second apart until the rule fires: all inside the minute 10:03, so they
			// close no candle and only the history can give the indicator a value.
			at := time.Date(2026, 12, 12, 10, 3, 30, 0, time.UTC)
			for range 25 {
				if store.alertCount() > 0 {
					break
				}
				if err := loop.Submit(ctx, []market.Tick{{Symbol: "BTC/USD", Price: 12, Time: at}}); err != nil {
					t.Fatal(err)
				}
				at = at.Add(time.Second)
				time.Sleep(20 * time.Millisecond)
			}

			if got, alerts := h.callCount(), store.alertCount(); got != tt.wantCalls || alerts != tt.wantAlerts {
				t.Fatalf("%d history calls, %d alerts; want %d calls, %d alerts", got, alerts, tt.wantCalls, tt.wantAlerts)
			}
		})
	}
}
