package service

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/ArmanKarapetyanG/alert-engine/app/rule"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/event"
)

type memoryStore struct {
	mu    sync.Mutex
	next  int64
	rules map[int64]rule.Rule
}

func (m *memoryStore) Create(_ context.Context, r *rule.Rule) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.next++
	r.ID = m.next
	if m.rules == nil {
		m.rules = map[int64]rule.Rule{}
	}
	m.rules[r.ID] = *r
	return nil
}

func (m *memoryStore) List(_ context.Context, userID string) ([]rule.Rule, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := []rule.Rule{}
	for id := int64(1); id <= m.next; id++ {
		if r, ok := m.rules[id]; ok && r.UserID == userID {
			out = append(out, r)
		}
	}
	return out, nil
}

func (m *memoryStore) Get(_ context.Context, userID string, id int64) (*rule.Rule, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.rules[id]
	if !ok || r.UserID != userID {
		return nil, rule.ErrNotFound
	}
	return &r, nil
}

func (m *memoryStore) Delete(_ context.Context, userID string, id int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if r, ok := m.rules[id]; !ok || r.UserID != userID {
		return rule.ErrNotFound
	}
	delete(m.rules, id)
	return nil
}

func (m *memoryStore) Count(_ context.Context, userID string) (int, error) {
	rules, err := m.List(context.Background(), userID)
	return len(rules), err
}

// Bodies V01-V08 are the public validation cases of .task/evals/public_cases.json.
func TestCreate(t *testing.T) {
	tests := []struct {
		name    string
		body    string
		reason  string // a part of the 400 reason; empty means the rule is accepted
		symbols []string
	}{
		{"V01 unsupported interval", `{"name": "bad interval", "symbols": ["EUR/USD"], "condition": {"left": {"indicator": {"name": "rsi", "interval": "13min", "time_period": 14}}, "op": "lt", "right": {"value": 30}}}`, "13min", nil},
		{"V02 unknown operator", `{"name": "bad op", "symbols": ["EUR/USD"], "condition": {"left": {"price": {}}, "op": "between", "right": {"value": 1}}}`, "between", nil},
		{"V03 unknown operand", `{"name": "bad operand", "symbols": ["EUR/USD"], "condition": {"left": {"vibes": {}}, "op": "gt", "right": {"value": 1}}}`, "vibes", nil},
		{"V04 missing right", `{"name": "no right", "symbols": ["EUR/USD"], "condition": {"left": {"price": {}}, "op": "gt"}}`, "right", nil},
		{"V05 empty symbols", `{"name": "no symbols", "symbols": [], "condition": {"left": {"price": {}}, "op": "gt", "right": {"value": 1}}}`, "symbols: must be a non-empty array", nil},
		{"V06 malformed JSON", `{"name": `, "body: must be a JSON object", nil},
		{"body of another JSON type", `[1, 2]`, "body: must be a JSON object with symbols and condition: got a JSON array", nil},
		{"V07 daily rule", `{"name": "ok daily", "symbols": ["AAPL"], "condition": {"left": {"indicator": {"name": "rsi", "interval": "1day", "time_period": 14}}, "op": "lt", "right": {"value": 30}}}`, "", []string{"AAPL"}},
		{"V08 stream rule", `{"name": "ok stream", "symbols": ["EUR/USD"], "condition": {"left": {"price": {}}, "op": "crosses_above", "right": {"value": 1.085}}}`, "", []string{"EUR/USD"}},
		{"symbols missing", `{"condition": {"left": {"price": {}}, "op": "gt", "right": {"value": 1}}}`, "symbols: must be a non-empty array", nil},
		{"symbol with a comma", `{"symbols": ["AAPL", "EUR/USD", "AAPL,MSFT"], "condition": {"left": {"price": {}}, "op": "gt", "right": {"value": 1}}}`, "symbols[2]:", nil},
		{"symbol not a string", `{"symbols": [1], "condition": {"left": {"price": {}}, "op": "gt", "right": {"value": 1}}}`, "symbols[0]: must be a string", nil},
		{"condition missing", `{"symbols": ["AAPL"]}`, "condition: required", nil},
		{"stream indicator", `{"symbols": ["EUR/USD"], "condition": {"left": {"indicator": {"name": "macd", "interval": "5min", "output": "macd_hist"}}, "op": "gt", "right": {"value": 0}}}`, "", []string{"EUR/USD"}},
		{"intraday indicator not on the stream", `{"symbols": ["EUR/USD"], "condition": {"left": {"indicator": {"name": "adx", "interval": "5min"}}, "op": "gt", "right": {"value": 25}}}`, `condition: indicator adx(5min): indicator "adx" is not computed on the stream: use one of bbands, ema, macd, roc, rsi, sma`, nil},
		{"intraday indicator parameter", `{"symbols": ["EUR/USD"], "condition": {"left": {"indicator": {"name": "bbands", "interval": "1h", "ma_type": "EMA"}}, "op": "gt", "right": {"price": {}}}}`, `condition: indicator bbands(1h,ma_type=EMA): ma_type: "EMA" is not supported: use SMA`, nil},
		{"window of a stream indicator above the bound", `{"symbols": ["EUR/USD"], "condition": {"left": {"indicator": {"name": "sma", "interval": "5min", "time_period": 100000}}, "op": "gt", "right": {"value": 1}}}`, `time_period: must be an integer from 1 to 400, got "100000"`, nil},
		{"daily indicator of the API that the stream does not compute", `{"symbols": ["AAPL"], "condition": {"left": {"indicator": {"name": "adx", "interval": "1day"}}, "op": "gt", "right": {"value": 25}}}`, "", []string{"AAPL"}},
		{"daily indicator the API does not have", `{"symbols": ["AAPL"], "condition": {"left": {"indicator": {"name": "vibes", "interval": "1day", "time_period": 14}}, "op": "lt", "right": {"value": 30}}}`, `condition: indicator vibes(1day,time_period=14): the API has no indicator "vibes"`, nil},
		{"output picks a line", `{"symbols": ["AAPL"], "condition": {"left": {"indicator": {"name": "macd", "interval": "1day", "output": "macd_signal"}}, "op": "gt", "right": {"value": 0}}}`, "", []string{"AAPL"}},
		{"unknown output of a daily indicator", `{"symbols": ["AAPL"], "condition": {"left": {"indicator": {"name": "macd", "interval": "1day", "output": "signal"}}, "op": "gt", "right": {"value": 0}}}`, `condition: indicator macd(1day,output=signal): unknown output "signal": use one of macd, macd_signal, macd_hist`, nil},
		{"unknown output of a stream indicator", `{"symbols": ["EUR/USD"], "condition": {"left": {"price": {}}, "op": "gt", "right": {"indicator": {"name": "bbands", "interval": "5min", "output": "middle"}}}}`, `unknown output "middle": use one of upper_band, middle_band, lower_band`, nil},
		{"output of an indicator with one line", `{"symbols": ["EUR/USD"], "condition": {"left": {"indicator": {"name": "rsi", "interval": "1min", "output": "macd"}}, "op": "lt", "right": {"value": 30}}}`, `unknown output "macd": use one of rsi`, nil},
		{"a stream indicator with daily data", `{"symbols": ["AAPL"], "condition": {"all": [{"left": {"indicator": {"name": "rsi", "interval": "5min"}}, "op": "lt", "right": {"value": 30}}, {"left": {"field": "statistics.valuations_metrics.trailing_pe"}, "op": "lt", "right": {"value": 30}}]}}`, "condition: rsi(5min) is computed on ticks and field statistics.valuations_metrics.trailing_pe is daily data: a rule runs on one of them, so make two rules", nil},
		{"a stream indicator with a daily one", `{"symbols": ["AAPL"], "condition": {"any": [{"left": {"indicator": {"name": "sma", "interval": "1h", "time_period": 20}}, "op": "gt", "right": {"indicator": {"name": "sma", "interval": "1day", "time_period": 20}}}]}}`, "is computed on ticks and sma(1day,time_period=20) is daily data", nil},
		{"the price with daily data is a daily rule", `{"symbols": ["AAPL"], "condition": {"left": {"price": {}}, "op": "gt", "right": {"indicator": {"name": "sma", "interval": "1day", "time_period": 20}}}}`, "", []string{"AAPL"}},
		{"duplicates dropped", `{"symbols": ["AAPL", "MSFT", "AAPL"], "condition": {"left": {"price": {}}, "op": "gt", "right": {"value": 1}}}`, "", []string{"AAPL", "MSFT"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := New(&memoryStore{}, &event.Topic[rule.Created]{}, &event.Topic[rule.Deleted]{})

			got, err := s.Create(context.Background(), "u1", []byte(tt.body))

			if tt.reason == "" {
				if err != nil {
					t.Fatalf("Create() error = %v, want success", err)
				}
				if strings.Join(got.Symbols, " ") != strings.Join(tt.symbols, " ") {
					t.Errorf("symbols = %v, want %v", got.Symbols, tt.symbols)
				}
				return
			}
			var invalid *rule.InvalidError
			if !errors.As(err, &invalid) {
				t.Fatalf("Create() error = %v, want InvalidError", err)
			}
			if !strings.Contains(invalid.Reason, tt.reason) {
				t.Errorf("reason = %q, want it to contain %q", invalid.Reason, tt.reason)
			}
		})
	}
}

// A client that hangs up during DELETE must not leave the engines watching a rule that no longer exists.
func TestDeleteAnnouncesAfterTheClientLeft(t *testing.T) {
	deleted := &event.Topic[rule.Deleted]{}
	var heard []int64
	deleted.Subscribe(func(ctx context.Context, e rule.Deleted) error {
		if err := ctx.Err(); err != nil {
			return err // what an engine's inbox does with a cancelled context
		}
		heard = append(heard, e.RuleID)
		return nil
	})
	s := New(&memoryStore{}, &event.Topic[rule.Created]{}, deleted)
	r, err := s.Create(context.Background(), "u1", []byte(`{"symbols": ["EUR/USD"], "condition": {"left": {"price": {}}, "op": "gt", "right": {"value": 1}}}`))
	if err != nil {
		t.Fatal(err)
	}
	gone, cancel := context.WithCancel(context.Background())
	cancel()

	err = s.Delete(gone, "u1", r.ID)

	if err != nil || len(heard) != 1 || heard[0] != r.ID {
		t.Fatalf("Delete() error = %v, engines heard %v, want rule %d announced", err, heard, r.ID)
	}
}
