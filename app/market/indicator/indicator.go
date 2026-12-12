// Package indicator computes price indicators incrementally on the closes of
// closed candles, with the formulas of the Twelve Data API, so that a value
// computed here matches the API on the same candles.
package indicator

import (
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strings"
)

// Indicator is one output of one indicator. Closes are added in candle order.
type Indicator interface {
	// Add takes the close of the next closed candle.
	Add(price float64)
	// Value is the indicator after the latest candle; false until it has seen enough candles.
	Value() (float64, bool)
}

// constructors is the registry: a new indicator is one file and one line here.
var constructors = map[string]func(params url.Values) (Indicator, error){
	"bbands": newBBands,
	"ema":    newEMA,
	"macd":   newMACD,
	"roc":    newROC,
	"rsi":    newRSI,
	"sma":    newSMA,
}

// lines are the indicators with several lines: the keys of `values` in the API
// response, in its order. A rule picks one with output and reads the first without it.
var lines = map[string][]string{
	"bbands": {"upper_band", "middle_band", "lower_band"},
	"macd":   {"macd", "macd_signal", "macd_hist"},
}

// New returns the indicator with the parameters of a rule operand, such as
// time_period. The error says what to fix.
func New(name string, params url.Values) (Indicator, error) {
	construct, ok := constructors[name]
	if !ok {
		return nil, fmt.Errorf("indicator %q is not computed on the stream: use one of %s", name, strings.Join(Names(), ", "))
	}
	if err := CheckOutput(name, params.Get("output")); err != nil {
		return nil, err
	}

	return construct(params)
}

// CheckOutput reports whether output names a line of the indicator. An
// indicator computed here with one line has the line of its name; the lines of
// an indicator only the API knows are not checked: its response decides.
func CheckOutput(name, output string) error {
	known := lines[name]
	if _, computed := constructors[name]; computed && known == nil {
		known = []string{name}
	}
	if output == "" || known == nil || slices.Contains(known, output) {
		return nil
	}

	return fmt.Errorf("unknown output %q: use one of %s", output, strings.Join(known, ", "))
}

// Names lists the indicators computed here, sorted.
func Names() []string {
	return slices.Sorted(maps.Keys(constructors))
}
