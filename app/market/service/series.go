package service

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/app/market"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule/condition"
)

// dailyBars is how many candles a series request asks for: enough history for
// the longest indicator warm-up and a backtest window.
const dailyBars = 400

// series is a parsed /time_series or indicator response: closed candles, oldest
// first. Thousands of them are cached, so it is flat: the keys once, the times
// as unix seconds and the values of all rows side by side.
type series struct {
	keys   []string  // the value keys of a row, in the API's order
	times  []int64   // candle times
	values []float64 // len(times) rows of len(keys) values, NaN where a row has none
}

// column returns the position of key in a row, -1 when the series has no such key.
func (s series) column(key string) int {
	return slices.Index(s.keys, key)
}

// at returns the candle time of row i and its value in column col; false when the row has none.
func (s series) at(i, col int) (time.Time, float64, bool) {
	if col < 0 {
		return time.Time{}, 0, false
	}
	v := s.values[i*len(s.keys)+col]
	return time.Unix(s.times[i], 0).UTC(), v, !math.IsNaN(v)
}

// row is one element of "values": its numeric keys in the API's order.
type row struct {
	time   time.Time
	keys   []string
	values []float64
}

func (r row) get(key string) (float64, bool) {
	for i, k := range r.keys {
		if k == key {
			return r.values[i], true
		}
	}
	return 0, false
}

// Daily returns the closed daily candles of a symbol, oldest first: the last dailyBars of them.
func (c *Client) Daily(ctx context.Context, symbol string) ([]market.Candle, error) {
	return c.candles(ctx, symbol, condition.IntervalDaily)
}

// Candles returns the closed candles of an intraday series, oldest first: the last dailyBars of them.
func (c *Client) Candles(ctx context.Context, symbol, interval string) ([]market.Candle, error) {
	if interval == condition.IntervalDaily {
		return nil, fmt.Errorf("candles: %q is not an intraday interval", interval)
	}
	return c.candles(ctx, symbol, interval)
}

func (c *Client) candles(ctx context.Context, symbol, interval string) ([]market.Candle, error) {
	rows, err := c.series(ctx, "time_series", "/time_series", symbol, interval, url.Values{}, "close")
	if err != nil {
		return nil, err
	}

	col := rows.column("close")
	candles := make([]market.Candle, 0, len(rows.times))
	for i := range rows.times {
		if t, price, ok := rows.at(i, col); ok {
			candles = append(candles, market.Candle{Time: t, Close: price})
		}
	}
	return candles, nil
}

// Indicator returns an indicator series on closed candles, keyed by candle time (see market.Candle.Time).
func (c *Client) Indicator(ctx context.Context, symbol string, spec condition.Indicator) (map[time.Time]float64, error) {
	params, err := url.ParseQuery(spec.Params)
	if err != nil {
		return nil, fmt.Errorf("indicator %s: %w", spec, err)
	}
	output := params.Get("output") // ours: names the value key, not sent to the API
	params.Del("output")

	rows, err := c.series(ctx, "indicator", "/"+spec.Name, symbol, spec.Interval, params)
	if err != nil {
		return nil, err
	}

	// Without an output the value is the key named like the indicator, else the API's first key.
	key := cmp.Or(output, spec.Name)
	if output == "" && rows.column(key) < 0 && len(rows.keys) > 0 {
		key = rows.keys[0]
	}
	col := rows.column(key)
	values := make(map[time.Time]float64, len(rows.times))
	for i := range rows.times {
		if t, v, ok := rows.at(i, col); ok {
			values[t] = v
		}
	}
	return values, nil
}

// series fetches the last dailyBars candles of a series and drops the one still
// open. keep names the row keys to keep; without it every numeric key is kept.
func (c *Client) series(ctx context.Context, kind, path, symbol, interval string, params url.Values, keep ...string) (series, error) {
	step, ok := condition.IntervalLength(interval)
	if !ok {
		return series{}, fmt.Errorf("unsupported interval %q", interval)
	}
	intraday := interval != condition.IntervalDaily
	params.Set("symbol", symbol)
	params.Set("interval", interval)
	params.Set("outputsize", strconv.Itoa(dailyBars))
	params.Set("order", "asc")
	if intraday {
		// Intraday bars in UTC whatever the exchange, so candle times match tick times.
		params.Set("timezone", "UTC")
	}

	value, err := c.get(ctx, kind, path, params, func(body []byte) (any, time.Time, error) {
		var response struct {
			Meta struct {
				ExchangeTimezone string `json:"exchange_timezone"`
			} `json:"meta"`
			Values []json.RawMessage `json:"values"`
		}
		if err := json.Unmarshal(body, &response); err != nil {
			return nil, time.Time{}, fmt.Errorf("twelve data: decode %s: %w", path, err)
		}
		// Forex and crypto series carry no exchange_timezone: their dates are UTC.
		loc := time.UTC
		if response.Meta.ExchangeTimezone != "" && !intraday {
			var err error
			if loc, err = time.LoadLocation(response.Meta.ExchangeTimezone); err != nil {
				return nil, time.Time{}, fmt.Errorf("twelve data: %s: %w", path, err)
			}
		}

		now := c.now().In(loc)
		today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
		expires := time.Date(now.Year(), now.Month(), now.Day()+1, 0, 0, 0, 0, loc)
		if intraday {
			expires = now.Truncate(step).Add(step)
		}

		rows := series{keys: keep, times: make([]int64, 0, len(response.Values))}
		for _, raw := range response.Values {
			r, err := parseRow(raw, loc, intraday)
			if err != nil {
				return nil, time.Time{}, fmt.Errorf("twelve data: %s: %w", path, err)
			}
			if (intraday && r.time.Add(step).After(now)) || (!intraday && !r.time.Before(today)) {
				continue
			}

			if len(rows.times) == 0 && len(keep) == 0 {
				rows.keys = r.keys
			}
			rows.times = append(rows.times, r.time.Unix())
			for _, key := range rows.keys {
				v, ok := r.get(key)
				if !ok {
					v = math.NaN()
				}
				rows.values = append(rows.values, v)
			}
		}
		return rows, expires, nil
	})
	if err != nil {
		return series{}, err
	}
	return value.(series), nil
}

// parseRow walks the tokens of one "values" element, because the order of its keys
// picks the value of an indicator with several outputs (bbands).
func parseRow(raw json.RawMessage, loc *time.Location, intraday bool) (row, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return row{}, errors.New("a values element is not an object")
	}

	var r row
	for decoder.More() {
		keyToken, err := decoder.Token()
		if err != nil {
			return row{}, err
		}
		key, _ := keyToken.(string)
		token, err := decoder.Token()
		if err != nil {
			return row{}, err
		}
		if delim, ok := token.(json.Delim); ok && (delim == '{' || delim == '[') {
			return row{}, fmt.Errorf("values.%s: nested value", key)
		}

		var text string
		switch v := token.(type) {
		case string:
			text = v
		case json.Number:
			text = v.String()
		default:
			continue // null: the value does not exist for this candle
		}
		if key == "datetime" {
			if intraday {
				r.time, err = time.ParseInLocation(time.DateTime, text, loc)
				r.time = r.time.UTC()
			} else {
				r.time, err = time.Parse(time.DateOnly, text)
			}
			if err != nil {
				return row{}, fmt.Errorf("datetime %q: %w", text, err)
			}
			continue
		}
		f, err := strconv.ParseFloat(text, 64)
		if err != nil {
			continue // a non-numeric key carries no value
		}
		r.keys = append(r.keys, key)
		r.values = append(r.values, f)
	}

	if r.time.IsZero() {
		return row{}, io.ErrUnexpectedEOF
	}
	return r, nil
}
