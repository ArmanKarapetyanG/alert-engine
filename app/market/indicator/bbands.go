package indicator

import (
	"math"
	"net/url"
)

// bbands is the Bollinger band selected by output: the SMA of the window plus
// or minus sd population standard deviations of the same window.
type bbands struct {
	window *ring
	sd     float64 // signed: +sd upper, 0 middle, -sd lower
}

func newBBands(params url.Values) (Indicator, error) {
	r := readParams(params, "time_period", "sd", "ma_type")
	period := r.period("time_period", 20)
	sd := r.positive("sd", 2)
	r.choice("ma_type", "SMA")
	output := r.choice("output", lines["bbands"]...)
	if r.err != nil {
		return nil, r.err
	}

	switch output {
	case "middle_band":
		sd = 0
	case "lower_band":
		sd = -sd
	}
	return &bbands{window: newRing(period), sd: sd}, nil
}

func (b *bbands) Add(price float64) {
	b.window.push(price)
}

// Value recomputes from the window: a running sum of squares would drift on an endless stream.
func (b *bbands) Value() (float64, bool) {
	n := float64(len(b.window.buf))
	var sum float64
	for _, p := range b.window.buf {
		sum += p
	}
	mean := sum / n
	var squares float64
	for _, p := range b.window.buf {
		squares += (p - mean) * (p - mean)
	}
	return mean + b.sd*math.Sqrt(squares/n), b.window.full()
}
