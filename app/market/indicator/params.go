package indicator

import (
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
)

// reader reads the parameters of one indicator with the Twelve Data names and
// defaults. The first error sticks, so a constructor checks it once at the end.
type reader struct {
	params url.Values
	err    error
}

// readParams rejects a parameter outside accepted and a series_type other
// than close: the stream only has closes. Every indicator takes output, which
// New has checked.
func readParams(params url.Values, accepted ...string) *reader {
	r := &reader{params: params}
	accepted = append(accepted, "series_type", "output")
	for name := range params {
		if !slices.Contains(accepted, name) {
			slices.Sort(accepted)
			r.fail("parameter %q is not supported: use %s", name, strings.Join(accepted, ", "))
			return r
		}
	}
	r.choice("series_type", "close")
	return r
}

// maxPeriod bounds the window of an indicator, and with it the memory of one:
// a series is warmed up with 400 candles, so a longer window would stay empty.
const maxPeriod = 400

// period reads an integer from 1 to maxPeriod.
func (r *reader) period(name string, def int) int {
	raw := r.params.Get(name)
	if raw == "" {
		return def
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || n > maxPeriod {
		r.fail("%s: must be an integer from 1 to %d, got %q", name, maxPeriod, raw)
	}
	return n
}

// positive reads a positive number.
func (r *reader) positive(name string, def float64) float64 {
	raw := r.params.Get(name)
	if raw == "" {
		return def
	}
	f, err := strconv.ParseFloat(raw, 64)
	if err != nil || !(f > 0) {
		r.fail("%s: must be a positive number, got %q", name, raw)
	}
	return f
}

// choice reads one of choices; the first is the default.
func (r *reader) choice(name string, choices ...string) string {
	raw := r.params.Get(name)
	if raw == "" {
		return choices[0]
	}
	if !slices.Contains(choices, raw) {
		r.fail("%s: %q is not supported: use %s", name, raw, strings.Join(choices, ", "))
	}
	return raw
}

func (r *reader) fail(format string, args ...any) {
	if r.err == nil {
		r.err = fmt.Errorf(format, args...)
	}
}
