package worker

import (
	"context"
	"errors"
	"io"
	"log/slog"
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
	mu     sync.Mutex
	fail   bool
	alerts []alert.Alert
	state  stream.State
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
	return nil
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
	loop := New(service.New(), store, ruleList{{ID: 1, UserID: "u", Symbols: []string{"EVAL:A"}, Condition: c}}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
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
