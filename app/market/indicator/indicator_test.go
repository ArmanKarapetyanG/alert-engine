package indicator

import (
	"encoding/json"
	"math"
	"net/url"
	"os"
	"strconv"
	"testing"
)

// TestMatchesAPI feeds daily closes and compares every value the API returned
// for the same candles. TASK.md level 4 allows 0.5%; the bound is 0.01%
// because 0.5% still passes an EMA with a wrong multiplier.
func TestMatchesAPI(t *testing.T) {
	var aapl struct {
		Closes []struct {
			Datetime string `json:"datetime"`
			Close    string `json:"close"`
		} `json:"closes"`
		Indicators map[string][]map[string]string `json:"indicators"`
	}
	readJSON(t, "testdata/aapl_1day.json", &aapl)
	var organizers struct {
		Candles map[string][]struct {
			Date  string  `json:"date"`
			Close float64 `json:"close"`
			SMA20 float64 `json:"sma_20"`
		} `json:"candles"`
	}
	readJSON(t, "testdata/public_sma20.json", &organizers)

	type series struct {
		symbol string
		dates  []string
		closes []float64
		want   map[string]float64 // API value by date
	}
	aaplSeries := func(api, key string) series {
		s := series{symbol: "AAPL", want: map[string]float64{}}
		for _, c := range aapl.Closes {
			s.dates = append(s.dates, c.Datetime)
			s.closes = append(s.closes, parse(t, c.Close))
		}
		for _, row := range aapl.Indicators[api] {
			s.want[row["datetime"]] = parse(t, row[key])
		}
		return s
	}
	sma20 := func(symbol string) series {
		s := series{symbol: symbol, want: map[string]float64{}}
		for _, c := range organizers.Candles[symbol] {
			s.dates = append(s.dates, c.Date)
			s.closes = append(s.closes, c.Close)
			s.want[c.Date] = c.SMA20
		}
		return s
	}

	tests := []struct {
		name   string
		params url.Values
		series series
	}{
		{"ema", nil, aaplSeries("ema", "ema")},
		{"rsi", nil, aaplSeries("rsi", "rsi")},
		{"roc", nil, aaplSeries("roc", "roc")},
		{"macd", nil, aaplSeries("macd", "macd")},
		{"macd", url.Values{"output": {"macd_signal"}}, aaplSeries("macd", "macd_signal")},
		{"macd", url.Values{"output": {"macd_hist"}}, aaplSeries("macd", "macd_hist")},
		{"bbands", nil, aaplSeries("bbands", "upper_band")},
		{"bbands", url.Values{"output": {"middle_band"}}, aaplSeries("bbands", "middle_band")},
		{"bbands", url.Values{"output": {"lower_band"}}, aaplSeries("bbands", "lower_band")},
		{"sma", url.Values{"time_period": {"20"}}, sma20("AAPL")},
		{"sma", url.Values{"time_period": {"20"}}, sma20("MSFT")},
		{"sma", url.Values{"time_period": {"20"}}, sma20("SPY")},
		{"sma", url.Values{"time_period": {"20"}}, sma20("BTC/USD")},
		{"sma", url.Values{"time_period": {"20"}}, sma20("ETH/USD")},
		{"sma", url.Values{"time_period": {"20"}}, sma20("EUR/USD")},
		{"sma", url.Values{"time_period": {"20"}}, sma20("GBP/USD")},
	}
	for _, tt := range tests {
		t.Run(tt.series.symbol+" "+tt.name+" "+tt.params.Encode(), func(t *testing.T) {
			ind, err := New(tt.name, tt.params)
			if err != nil {
				t.Fatal(err)
			}

			compared, worst := 0, 0.0
			for i, price := range tt.series.closes {
				ind.Add(price)
				want, ok := tt.series.want[tt.series.dates[i]]
				got, ready := ind.Value()
				if !ok || !ready {
					continue
				}
				// A value near zero (macd_hist, roc) is compared against the scale of the series instead.
				rel := math.Abs(got-want) / math.Max(math.Abs(want), 1)
				if rel > 1e-4 {
					t.Errorf("%s: got %v, API %v", tt.series.dates[i], got, want)
				}
				compared++
				worst = max(worst, rel)
			}
			if compared < 20 {
				t.Errorf("compared %d values, want at least 20", compared)
			}
			t.Logf("compared %d values, worst relative error %.2g", compared, worst)
		})
	}
}

// TestSeriesStart feeds a series from its very first candle and compares with
// the API on the same candles: no value while the API pads with 0, then the
// API's values. This is what an EVAL: symbol sees, which has no warm-up.
func TestSeriesStart(t *testing.T) {
	var arm struct {
		Closes []struct {
			Close string `json:"close"`
		} `json:"closes"`
		Indicators map[string][]map[string]string `json:"indicators"`
	}
	readJSON(t, "testdata/arm_1week_start.json", &arm)

	fast := url.Values{"fast_period": {"5"}, "slow_period": {"13"}, "signal_period": {"4"}}
	long := url.Values{"fast_period": {"3"}, "slow_period": {"10"}, "signal_period": {"16"}}
	with := func(params url.Values, output string) url.Values {
		out := url.Values{"output": {output}}
		for k, v := range params {
			out[k] = v
		}
		return out
	}
	tests := []struct {
		name   string
		params url.Values
		api    string // the fixture series
		first  string // the key whose first non-zero row is the indicator's first value
		key    string
	}{
		{"ema", url.Values{"time_period": {"9"}}, "ema", "ema", "ema"},
		{"rsi", url.Values{"time_period": {"14"}}, "rsi", "rsi", "rsi"},
		{"macd", nil, "macd", "macd", "macd"},
		{"macd", with(nil, "macd_signal"), "macd", "macd", "macd_signal"},
		{"macd", with(nil, "macd_hist"), "macd", "macd", "macd_hist"},
		{"macd", fast, "macd_5_13_4", "macd", "macd"},
		{"macd", with(fast, "macd_signal"), "macd_5_13_4", "macd", "macd_signal"},
		{"macd", with(fast, "macd_hist"), "macd_5_13_4", "macd", "macd_hist"},
		{"macd", long, "macd_3_10_16", "macd", "macd"},
		{"macd", with(long, "macd_signal"), "macd_3_10_16", "macd", "macd_signal"},
		{"macd", with(long, "macd_hist"), "macd_3_10_16", "macd", "macd_hist"},
	}
	for _, tt := range tests {
		t.Run(tt.name+" "+tt.params.Encode(), func(t *testing.T) {
			ind, err := New(tt.name, tt.params)
			if err != nil {
				t.Fatal(err)
			}

			rows := arm.Indicators[tt.api]
			started := false
			for i, c := range arm.Closes {
				ind.Add(parse(t, c.Close))
				started = started || parse(t, rows[i][tt.first]) != 0
				want := parse(t, rows[i][tt.key])
				got, ready := ind.Value()
				if ready != started {
					t.Fatalf("candle %d: has a value = %v, the API %v", i+1, ready, started)
				}
				if ready && math.Abs(got-want) > 1e-4*math.Max(math.Abs(want), 1) {
					t.Errorf("candle %d: got %v, API %v", i+1, got, want)
				}
			}
			if !started {
				t.Error("the API series never starts")
			}
		})
	}
}

// TestFirstValue checks the warm-up of each indicator, from its definition.
func TestFirstValue(t *testing.T) {
	tests := []struct {
		name   string
		params url.Values
		closes int // closes needed for the first value
	}{
		{"sma", url.Values{"time_period": {"5"}}, 5},
		{"ema", url.Values{"time_period": {"5"}}, 5},
		{"rsi", url.Values{"time_period": {"5"}}, 6},
		{"roc", url.Values{"time_period": {"5"}}, 6},
		{"bbands", url.Values{"time_period": {"5"}}, 5},
		{"macd", url.Values{"fast_period": {"3"}, "slow_period": {"6"}, "signal_period": {"4"}}, 8},
		{"macd", nil, 33},
	}
	for _, tt := range tests {
		t.Run(tt.name+" "+tt.params.Encode(), func(t *testing.T) {
			ind, err := New(tt.name, tt.params)
			if err != nil {
				t.Fatal(err)
			}

			for i := 1; i <= tt.closes; i++ {
				ind.Add(100 + float64(i%3))
				if _, ok := ind.Value(); ok != (i == tt.closes) {
					t.Fatalf("after %d closes ready = %v, want first value after %d", i, ok, tt.closes)
				}
			}
		})
	}
}

func readJSON(t *testing.T, path string, v any) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, v); err != nil {
		t.Fatal(err)
	}
}

func parse(t *testing.T, s string) float64 {
	t.Helper()
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		t.Fatalf("parse %q: %v", s, err)
	}
	return f
}
