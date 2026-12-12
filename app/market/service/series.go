package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/app/market"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule/condition"
)

// dailyBars is how many candles a series request asks for: enough history for
// the longest indicator warm-up and a backtest window.
const dailyBars = 400

var intradayIntervals = map[string]time.Duration{
	"1min": time.Minute, "5min": 5 * time.Minute, "15min": 15 * time.Minute, "30min": 30 * time.Minute,
	"45min": 45 * time.Minute, "1h": time.Hour, "2h": 2 * time.Hour, "4h": 4 * time.Hour, "8h": 8 * time.Hour,
}

// series is a parsed /time_series or indicator response: closed candles, oldest first.
type series []row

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
	rows, err := c.series(ctx, "time_series", "/time_series", symbol, condition.IntervalDaily, url.Values{})
	if err != nil {
		return nil, err
	}

	candles := make([]market.Candle, 0, len(rows))
	for _, r := range rows {
		if price, ok := r.get("close"); ok {
			candles = append(candles, market.Candle{Time: r.time, Close: price})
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

	values := make(map[time.Time]float64, len(rows))
	for _, r := range rows {
		key := output
		if key == "" {
			key = spec.Name
			if _, ok := r.get(key); !ok && len(r.keys) > 0 {
				key = r.keys[0]
			}
		}
		if v, ok := r.get(key); ok {
			values[r.time] = v
		}
	}
	return values, nil
}

// series fetches the last dailyBars candles of a series and drops the one still open.
func (c *Client) series(ctx context.Context, kind, path, symbol, interval string, params url.Values) (series, error) {
	step, intraday := intradayIntervals[interval]
	if !intraday && interval != condition.IntervalDaily {
		return nil, fmt.Errorf("unsupported interval %q", interval)
	}
	params.Set("symbol", symbol)
	params.Set("interval", interval)
	params.Set("outputsize", strconv.Itoa(dailyBars))
	params.Set("order", "asc")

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
		if response.Meta.ExchangeTimezone != "" {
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

		rows := make(series, 0, len(response.Values))
		for _, raw := range response.Values {
			r, err := parseRow(raw, loc, intraday)
			if err != nil {
				return nil, time.Time{}, fmt.Errorf("twelve data: %s: %w", path, err)
			}
			if (intraday && r.time.Add(step).After(now)) || (!intraday && !r.time.Before(today)) {
				continue
			}
			rows = append(rows, r)
		}
		return rows, expires, nil
	})
	if err != nil {
		return nil, err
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
