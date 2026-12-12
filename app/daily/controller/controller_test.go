package controller

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/ArmanKarapetyanG/alert-engine/app/daily/service"
	"github.com/ArmanKarapetyanG/alert-engine/app/market"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule/condition"
)

type missingSymbol struct{}

func (missingSymbol) Error() string  { return "symbol not found" }
func (missingSymbol) NotFound() bool { return true }

type fakeMarket struct{}

func (fakeMarket) Daily(_ context.Context, symbol string) ([]market.Candle, error) {
	if symbol != "AAPL" {
		return nil, missingSymbol{}
	}
	return []market.Candle{
		{Time: time.Date(2026, 11, 10, 0, 0, 0, 0, time.UTC), Close: 350},
		{Time: time.Date(2026, 11, 11, 0, 0, 0, 0, time.UTC), Close: 355.63},
		{Time: time.Date(2026, 11, 12, 0, 0, 0, 0, time.UTC), Close: 354},
	}, nil
}

func (fakeMarket) Indicator(context.Context, string, condition.Indicator) (map[time.Time]float64, error) {
	return nil, nil
}

func (fakeMarket) Field(context.Context, string, string) (float64, bool, error) {
	return 0, false, nil
}

type fakeRules struct{ rule *rule.Rule }

func (f fakeRules) Get(_ context.Context, _ string, id int64) (*rule.Rule, error) {
	if id != f.rule.ID {
		return nil, rule.ErrNotFound
	}
	return f.rule, nil
}

func TestBacktest(t *testing.T) {
	cond, err := condition.Parse([]byte(`{"left": {"price": {}}, "op": "crosses_above", "right": {"value": 355}}`))
	if err != nil {
		t.Fatal(err)
	}
	rules := fakeRules{rule: &rule.Rule{ID: 1, UserID: "u", Symbols: []string{"AAPL", "NOPE/USD"}, Condition: cond}}
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	New(service.New(fakeMarket{}, rules), slog.New(slog.DiscardHandler)).Register(engine)

	tests := []struct {
		url    string
		status int
		body   string
	}{
		{"/users/u/rules/1/backtest", http.StatusOK,
			`{"alerts":[{"symbol":"AAPL","triggered_at":"2026-11-11","values":{"price":355.63}}],"warnings":["NOPE/USD: symbol not found"]}`},
		{"/users/u/rules/1/backtest?days=abc", http.StatusBadRequest,
			`{"error":"days: must be a whole number of trading days, for example 30"}`},
		{"/users/u/rules/1/backtest?days=0", http.StatusBadRequest, `{"error":"days: must be 1..365"}`},
		{"/users/u/rules/2/backtest", http.StatusNotFound, `{"error":"rule 2 not found"}`},
		{"/users/u/rules/x/backtest", http.StatusNotFound, `{"error":"rule x not found"}`},
	}
	for _, tc := range tests {
		t.Run(tc.url, func(t *testing.T) {
			w := httptest.NewRecorder()
			engine.ServeHTTP(w, httptest.NewRequest(http.MethodGet, tc.url, nil))
			body, _ := io.ReadAll(w.Body)
			if w.Code != tc.status || strings.TrimSpace(string(body)) != tc.body {
				t.Errorf("got %d %s, want %d %s", w.Code, body, tc.status, tc.body)
			}
		})
	}
}
