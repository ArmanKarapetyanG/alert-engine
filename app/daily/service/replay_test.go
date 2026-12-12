package service

import (
	"encoding/json"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/app/market"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule/condition"
)

// TestReplayPublicCases replays the organizers' public daily and fundamentals
// cases on their fixture candles and compares with their expected firings.
func TestReplayPublicCases(t *testing.T) {
	var fixture struct {
		Candles map[string][]struct {
			Date  string  `json:"date"`
			Close float64 `json:"close"`
			RSI   float64 `json:"rsi_14"`
			SMA   float64 `json:"sma_20"`
		} `json:"candles"`
		Earnings map[string]struct {
			Earnings []map[string]any `json:"earnings"`
		} `json:"earnings"`
	}
	var cases map[string]json.RawMessage
	readJSON(t, "testdata/public_candles.json", &fixture)
	readJSON(t, "testdata/public_cases.json", &cases)

	type expected struct {
		Symbol string `json:"symbol"`
		Date   string `json:"date"`
	}
	type publicCase struct {
		ID   string `json:"id"`
		Rule struct {
			Symbols   []string        `json:"symbols"`
			Condition json.RawMessage `json:"condition"`
		} `json:"rule"`
		Days     int        `json:"days"`
		Expected []expected `json:"expected"`
	}
	var table []publicCase
	for _, kind := range []string{"daily", "fundamentals"} {
		var part []publicCase
		if err := json.Unmarshal(cases[kind], &part); err != nil {
			t.Fatalf("%s: %v", kind, err)
		}
		table = append(table, part...)
	}
	if len(table) != 16 {
		t.Fatalf("got %d cases, want 16", len(table))
	}

	for _, tc := range table {
		t.Run(tc.ID, func(t *testing.T) {
			cond, err := condition.Parse(tc.Rule.Condition)
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			needs := cond.Needs()

			got := []expected{}
			for _, symbol := range tc.Rule.Symbols {
				var candles []market.Candle
				series := indicatorSeries{}
				for _, spec := range needs.Indicators {
					series[spec] = map[time.Time]float64{}
				}
				for _, row := range fixture.Candles[symbol] {
					at, err := time.Parse(time.DateOnly, row.Date)
					if err != nil {
						t.Fatal(err)
					}
					candles = append(candles, market.Candle{Time: at, Close: row.Close})
					for _, spec := range needs.Indicators {
						switch spec {
						case condition.Indicator{Name: "rsi", Interval: "1day", Params: "time_period=14"}:
							series[spec][at] = row.RSI
						case condition.Indicator{Name: "sma", Interval: "1day", Params: "time_period=20"}:
							series[spec][at] = row.SMA
						default:
							t.Fatalf("no fixture series for %s", spec)
						}
					}
				}

				fields := map[string]float64{}
				for _, path := range needs.Fields {
					reports := fixture.Earnings[symbol].Earnings
					for i, report := range reports {
						for key, v := range report {
							if f, ok := v.(float64); ok && path == "earnings.earnings."+strconv.Itoa(i)+"."+key {
								fields[path] = f
							}
						}
					}
				}

				for _, f := range replay(cond, candles, series, fields, tc.Days) {
					got = append(got, expected{Symbol: symbol, Date: f.Date.Format(time.DateOnly)})
				}
			}

			if !slices.Equal(got, tc.Expected) {
				t.Errorf("got %v, want %v", got, tc.Expected)
			}
		})
	}
}

func readJSON(t *testing.T, path string, v any) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, v); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
}
