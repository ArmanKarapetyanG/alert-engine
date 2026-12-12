package service

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/app/market"
)

func TestCandles(t *testing.T) {
	// Shapes of real /time_series answers with timezone=UTC (BTC/USD 1min, 12.12): datetimes
	// are UTC bar starts; a stock's meta still names its exchange time zone.
	bodies := map[string]string{
		"BTC/USD": `{"meta": {"symbol": "BTC/USD", "interval": "1min", "exchange": "Binance", "type": "Digital Currency"}, "values": [
			{"datetime": "2026-12-12 10:28:00", "open": "47707.93", "close": "47685.79"},
			{"datetime": "2026-12-12 10:29:00", "open": "47685.78", "close": "47693.3"},
			{"datetime": "2026-12-12 10:30:00", "open": "47693.3", "close": "47700"}], "status": "ok"}`,
		"AAPL": `{"meta": {"symbol": "AAPL", "interval": "5min", "exchange_timezone": "America/New_York"}, "values": [
			{"datetime": "2026-12-11 20:50:00", "close": "250.5"},
			{"datetime": "2026-12-11 20:55:00", "close": "251"}], "status": "ok"}`,
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("timezone") != "UTC" || q.Get("order") != "asc" {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"code": 400, "message": "ask for UTC, oldest first", "status": "error"}`)
			return
		}
		_, _ = io.WriteString(w, bodies[q.Get("symbol")])
	}))
	defer server.Close()

	c := New(Config{BaseURL: server.URL, APIKey: "k", CreditsPerMinute: 610}, slog.New(slog.DiscardHandler))
	c.now = func() time.Time { return time.Date(2026, 12, 12, 10, 30, 31, 0, time.UTC) }
	c.budget.now = c.now
	at := func(d, h, m int) time.Time { return time.Date(2026, 12, d, h, m, 0, 0, time.UTC) }

	tests := []struct {
		name, symbol, interval string
		want                   []market.Candle
	}{
		{"the bar still open at 10:30:31 is dropped", "BTC/USD", "1min",
			[]market.Candle{{Time: at(12, 10, 28), Close: 47685.79}, {Time: at(12, 10, 29), Close: 47693.3}}},
		{"times stay UTC when meta names an exchange time zone", "AAPL", "5min",
			[]market.Candle{{Time: at(11, 20, 50), Close: 250.5}, {Time: at(11, 20, 55), Close: 251}}},
	}
	for _, tt := range tests {
		got, err := c.Candles(context.Background(), tt.symbol, tt.interval)
		if err != nil {
			t.Fatalf("%s: %v", tt.name, err)
		}
		if !slices.Equal(got, tt.want) {
			t.Errorf("%s: Candles = %v, want %v", tt.name, got, tt.want)
		}
	}
}
