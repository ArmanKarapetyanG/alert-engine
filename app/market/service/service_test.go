package service

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/app/market"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule/condition"
)

func TestBudget(t *testing.T) {
	start := time.Date(2026, 12, 12, 10, 0, 30, 0, time.UTC)
	type step struct {
		at       time.Duration // after start
		exhaust  bool          // a 429 arrives instead of a reservation
		bg       bool          // a background request
		wantWait time.Duration
	}
	tests := []struct {
		name  string
		limit int
		steps []step
	}{
		{"N requests pass within a minute", 3, []step{
			{at: 0}, {at: 10 * time.Second}, {at: 29 * time.Second},
		}},
		{"request N+1 waits until the oldest of the last N is a minute old", 2, []step{
			{at: 0}, {at: time.Second},
			{at: 15 * time.Second, wantWait: 45250 * time.Millisecond},
			{at: 60250 * time.Millisecond},
			{at: 60500 * time.Millisecond, wantWait: 750 * time.Millisecond},
		}},
		{"a 429 blocks until the next calendar minute", 5, []step{
			{at: 0}, {at: time.Second, exhaust: true},
			{at: 2 * time.Second, wantWait: 28250 * time.Millisecond},
			{at: 35 * time.Second},
		}},
		{"background requests leave a fifth of the credits to interactive ones", 5, []step{
			{at: 0, bg: true}, {at: time.Second, bg: true}, {at: 2 * time.Second, bg: true}, {at: 3 * time.Second, bg: true},
			{at: 4 * time.Second, bg: true, wantWait: 56250 * time.Millisecond},
			{at: 5 * time.Second},
			{at: 6 * time.Second, wantWait: 54250 * time.Millisecond},
		}},
		{"a background request waits only for the reserve to be free again", 5, []step{
			{at: 0}, {at: time.Second}, {at: 2 * time.Second}, {at: 3 * time.Second},
			{at: 10 * time.Second, bg: true, wantWait: 50250 * time.Millisecond},
			{at: 61250 * time.Millisecond, bg: true},
		}},
		{"below five credits there is no reserve", 4, []step{
			{at: 0, bg: true}, {at: time.Second, bg: true}, {at: 2 * time.Second, bg: true}, {at: 3 * time.Second, bg: true},
			{at: 4 * time.Second, bg: true, wantWait: 56250 * time.Millisecond},
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := newBudget(tt.limit)
			for i, s := range tt.steps {
				b.now = func() time.Time { return start.Add(s.at) }
				if s.exhaust {
					b.exhaust()
					continue
				}
				if got := b.spend(s.bg); got != s.wantWait {
					t.Errorf("step %d at +%v: wait %v, want %v", i, s.at, got, s.wantWait)
				}
			}
		})
	}
}

func TestResolve(t *testing.T) {
	// The /earnings response of AAPL from the organizers' public_candles.json, trimmed to two rows.
	earnings := `{"meta": {"symbol": "AAPL"}, "earnings": [
		{"date": "2026-11-02", "time": "After Hours", "eps_estimate": 1.98, "eps_actual": 2.1, "difference": 0.12, "surprise_prc": 6.06},
		{"date": "2026-07-30", "time": "After Hours", "eps_estimate": 1.89, "eps_actual": null, "difference": 0.13, "surprise_prc": 6.88}],
		"status": "ok"}`
	statistics := `{"meta": {"symbol": "AAPL"}, "statistics": {"valuations_metrics": {"trailing_pe": 38.02116, "forward_pe": "32.5"}}}`
	tests := []struct {
		doc, endpoint string
		path          []string
		want          float64
		wantOK        bool
	}{
		{earnings, "earnings", []string{"earnings", "0", "surprise_prc"}, 6.06, true},
		{earnings, "earnings", []string{"earnings", "1", "surprise_prc"}, 6.88, true},
		{earnings, "earnings", []string{"earnings", "5", "surprise_prc"}, 0, false},
		{earnings, "earnings", []string{"earnings", "1", "eps_actual"}, 0, false},
		{earnings, "earnings", []string{"earnings", "0", "time"}, 0, false},
		{earnings, "earnings", []string{"earnings", "0", "no_such_key"}, 0, false},
		{earnings, "earnings", []string{"0", "eps_estimate"}, 1.98, true},
		{statistics, "statistics", []string{"valuations_metrics", "trailing_pe"}, 38.02116, true},
		{statistics, "statistics", []string{"statistics", "valuations_metrics", "trailing_pe"}, 38.02116, true},
		{statistics, "statistics", []string{"valuations_metrics", "forward_pe"}, 32.5, true},
		{statistics, "statistics", []string{"valuations_metrics"}, 0, false},
	}
	for _, tt := range tests {
		var doc any
		if err := json.Unmarshal([]byte(tt.doc), &doc); err != nil {
			t.Fatal(err)
		}
		got, ok := resolve(doc, tt.endpoint, tt.path)
		if got != tt.want || ok != tt.wantOK {
			t.Errorf("%s %v = (%v, %v), want (%v, %v)", tt.endpoint, tt.path, got, ok, tt.want, tt.wantOK)
		}
	}
}

func TestSeries(t *testing.T) {
	bodies := map[string]string{
		"/time_series": `{"meta": {"symbol": "AAPL", "interval": "1day", "exchange_timezone": "America/New_York"}, "values": [
			{"datetime": "2026-12-10", "open": "99", "close": "100.5"},
			{"datetime": "2026-12-11", "open": "100", "close": "101.25"},
			{"datetime": "2026-12-12", "open": "101", "close": "102"}], "status": "ok"}`,
		"/rsi": `{"meta": {"symbol": "BTC/USD", "interval": "1day"}, "values": [
			{"datetime": "2026-12-11", "rsi": "42.81846"},
			{"datetime": "2026-12-12", "rsi": "40.60667"}], "status": "ok"}`,
		"/bbands": `{"meta": {"symbol": "BTC/USD", "interval": "1day"}, "values": [
			{"datetime": "2026-12-11", "upper_band": "66744.5", "middle_band": "53715.25", "lower_band": "40686.0"}], "status": "ok"}`,
		"/ema": `{"meta": {"symbol": "BTC/USD", "interval": "1day"}, "values": [{"datetime": "2026-12-11", "ema": "47000"}], "status": "ok"}`,
	}
	var mu sync.Mutex
	hits := map[string]int{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hits[r.URL.Path]++
		n := hits[r.URL.Path]
		mu.Unlock()
		if r.Header.Get("Authorization") != "apikey k" || r.URL.Query().Has("apikey") || r.URL.Query().Has("output") {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if r.URL.Path == "/ema" && n == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"code": 429, "message": "You have run out of API credits for the current minute.", "status": "error"}`)
			return
		}
		_, _ = io.WriteString(w, bodies[r.URL.Path])
	}))
	defer server.Close()

	now := time.Date(2026, 12, 12, 15, 0, 10, 0, time.UTC)
	c := New(Config{BaseURL: server.URL, APIKey: "k", CreditsPerMinute: 610}, slog.New(slog.DiscardHandler))
	c.now = func() time.Time { return now }
	c.budget.now = c.now
	c.budget.sleep = func(_ context.Context, d time.Duration) error { now = now.Add(d); return nil }
	ctx := context.Background()
	day := func(d int) time.Time { return time.Date(2026, 12, d, 0, 0, 0, 0, time.UTC) }

	for range 2 {
		candles, err := c.Daily(ctx, "AAPL")
		if err != nil {
			t.Fatal(err)
		}
		want := []market.Candle{{Time: day(10), Close: 100.5}, {Time: day(11), Close: 101.25}}
		if len(candles) != len(want) || candles[0] != want[0] || candles[1] != want[1] {
			t.Errorf("Daily = %v, want %v", candles, want)
		}
	}

	indicators := []struct {
		spec condition.Indicator
		want map[time.Time]float64
	}{
		{condition.Indicator{Name: "rsi", Interval: "1day", Params: "time_period=14"}, map[time.Time]float64{day(11): 42.81846}},
		{condition.Indicator{Name: "bbands", Interval: "1day"}, map[time.Time]float64{day(11): 66744.5}},
		{condition.Indicator{Name: "bbands", Interval: "1day", Params: "output=lower_band"}, map[time.Time]float64{day(11): 40686}},
		{condition.Indicator{Name: "ema", Interval: "1day", Params: "time_period=9"}, map[time.Time]float64{day(11): 47000}},
	}
	for _, tt := range indicators {
		got, err := c.Indicator(ctx, "BTC/USD", tt.spec)
		if err != nil {
			t.Fatalf("%s: %v", tt.spec, err)
		}
		if len(got) != len(tt.want) || got[day(11)] != tt.want[day(11)] {
			t.Errorf("%s = %v, want %v", tt.spec, got, tt.want)
		}
	}

	wantHits := map[string]int{"/time_series": 1, "/rsi": 1, "/bbands": 1, "/ema": 2}
	for path, want := range wantHits {
		if hits[path] != want {
			t.Errorf("%s requests = %d, want %d", path, hits[path], want)
		}
	}
	if want := time.Date(2026, 12, 12, 15, 1, 0, 0, time.UTC); now.Before(want) {
		t.Errorf("after the 429 the clock is %v: the retry was sent before the next minute %v", now, want)
	}
}

// The public evals create a rule and backtest it at once: the backtest asks for
// what the daily worker has just started to fetch.
func TestBacktestMeetsBackgroundRequest(t *testing.T) {
	tests := []struct {
		name      string
		spent     int  // background requests before: 4 of 5 credits leave the background view none
		onTheWire bool // the API has the background request and has not answered yet
	}{
		{name: "a background request held back for the reserve: the backtest sends its own", spent: 4},
		{name: "a background request already on the wire: the backtest shares it", onTheWire: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			arrived, release := make(chan struct{}, 2), make(chan struct{})
			var once sync.Once
			answer := func() { once.Do(func() { close(release) }) }
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("symbol") == "AAPL" {
					arrived <- struct{}{}
					if tt.onTheWire {
						<-release
					}
				}
				_, _ = io.WriteString(w, `{"statistics": {"pe": 30}}`)
			}))
			defer server.Close()
			defer answer()
			c := New(Config{BaseURL: server.URL, APIKey: "k", CreditsPerMinute: 5}, slog.New(slog.DiscardHandler))
			held := make(chan struct{}, 1)
			c.budget.sleep = func(ctx context.Context, _ time.Duration) error {
				held <- struct{}{}
				<-ctx.Done()
				return ctx.Err()
			}
			background := c.Background()
			for i := range tt.spent {
				if _, _, err := background.Field(context.Background(), fmt.Sprintf("S%d", i), "statistics.pe"); err != nil {
					t.Fatal(err)
				}
			}
			worker, stopWorker := context.WithCancel(context.Background())
			defer stopWorker()
			go func() { _, _, _ = background.Field(worker, "AAPL", "statistics.pe") }()
			if tt.onTheWire {
				<-arrived
			} else {
				<-held
			}

			backtest := make(chan error, 1)
			go func() {
				pe, ok, err := c.Field(context.Background(), "AAPL", "statistics.pe")
				if err == nil && (!ok || pe != 30) {
					err = fmt.Errorf("statistics.pe = %v, %t", pe, ok)
				}
				backtest <- err
			}()

			if tt.onTheWire {
				select {
				case <-arrived:
					t.Fatal("the backtest sent a second request for what is already on the wire")
				case <-time.After(100 * time.Millisecond):
				}
				answer()
			}
			select {
			case err := <-backtest:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("the backtest waits behind the background request")
			}
		})
	}
}
