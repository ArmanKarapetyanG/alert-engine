package condition

import (
	"encoding/json"
	"math"
	"net/url"
	"regexp"
	"strings"
	"time"
)

var namePattern = regexp.MustCompile(`^[a-z0-9_]+$`)

// intervals are the candle intervals a rule may name, shortest first: a new
// interval is one line here, and the engine and the market client follow.
var intervals = []struct {
	name   string
	length time.Duration
}{
	{"1min", time.Minute}, {"5min", 5 * time.Minute}, {"15min", 15 * time.Minute}, {"30min", 30 * time.Minute},
	{"1h", time.Hour}, {"2h", 2 * time.Hour}, {"4h", 4 * time.Hour}, {IntervalDaily, 24 * time.Hour},
}

// IntervalLength returns how long a candle of a supported interval lasts.
func IntervalLength(interval string) (time.Duration, bool) {
	for _, i := range intervals {
		if i.name == interval {
			return i.length, true
		}
	}
	return 0, false
}

func intervalNames() string {
	names := make([]string, len(intervals))
	for i, interval := range intervals {
		names[i] = interval.name
	}
	return strings.Join(names, ", ")
}

// Param returns the value of one parameter in its canonical form.
func (i Indicator) Param(name string) (string, bool) {
	q, err := url.ParseQuery(i.Params)
	if err != nil || !q.Has(name) {
		return "", false
	}
	return q.Get(name), true
}

// String is the indicator's label in an alert, for example "rsi(5min,time_period=14)".
func (i Indicator) String() string {
	if i.Params == "" {
		return i.Name + "(" + i.Interval + ")"
	}
	params, err := url.QueryUnescape(strings.ReplaceAll(i.Params, "&", ","))
	if err != nil {
		params = i.Params
	}
	return i.Name + "(" + i.Interval + "," + params + ")"
}

func parseIndicator(raw json.RawMessage, path string) (operand, error) {
	obj, err := object(raw, path)
	if err != nil {
		return nil, pathError(path, "must be an object, for example {\"name\": \"rsi\", \"interval\": \"5min\", \"time_period\": 14}")
	}

	var spec Indicator
	if json.Unmarshal(obj["name"], &spec.Name) != nil || !namePattern.MatchString(spec.Name) {
		return nil, pathError(path+".name", "is required: an indicator name in lower case letters, digits and underscores, for example \"rsi\"")
	}
	if _, ok := obj["interval"]; !ok {
		return nil, pathError(path+".interval", "is required: use one of %s", intervalNames())
	}
	notText := json.Unmarshal(obj["interval"], &spec.Interval) != nil
	if _, ok := IntervalLength(spec.Interval); notText || !ok {
		return nil, pathError(path+".interval", "unsupported interval %s: use one of %s", obj["interval"], intervalNames())
	}

	params := url.Values{}
	for k, v := range obj {
		if k == "name" || k == "interval" {
			continue
		}
		if !namePattern.MatchString(k) {
			return nil, pathError(path+"."+k, "a parameter name uses lower case letters, digits and underscores")
		}
		f, isNumber := number(v)
		if k == "time_period" && (!isNumber || f < 1 || f != math.Trunc(f)) {
			return nil, pathError(path+"."+k, "must be a positive integer, for example 14")
		}
		if isNumber {
			params.Set(k, formatNumber(f))
			continue
		}
		var s string
		if json.Unmarshal(v, &s) != nil {
			return nil, pathError(path+"."+k, "must be a number or a string")
		}
		params.Set(k, s)
	}
	spec.Params = params.Encode()

	return spec, nil
}

func (i Indicator) value(v Values) (float64, bool) { return v.Indicator(i) }
func (i Indicator) label() string                  { return i.String() }
func (i Indicator) need(n *Needs)                  { n.addIndicator(i) }
