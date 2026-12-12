package condition

import (
	"encoding/json"
	"math"
	"net/url"
	"regexp"
	"slices"
	"strings"
)

var (
	namePattern = regexp.MustCompile(`^[a-z0-9_]+$`)
	intervals   = []string{"1min", "5min", "15min", "30min", "1h", "2h", "4h", IntervalDaily}
)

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
		return nil, pathError(path+".interval", "is required: use one of %s", strings.Join(intervals, ", "))
	}
	if json.Unmarshal(obj["interval"], &spec.Interval) != nil || !slices.Contains(intervals, spec.Interval) {
		return nil, pathError(path+".interval", "unsupported interval %s: use one of %s", obj["interval"], strings.Join(intervals, ", "))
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
