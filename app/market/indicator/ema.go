package indicator

import "net/url"

// ema is the exponential moving average, seeded with the SMA of the first
// period closes and then smoothed with 2/(period+1), as TA-Lib and the API do.
type ema struct {
	period int
	count  int // closes seen, saturating at period
	value  float64
}

func newEMA(params url.Values) (Indicator, error) {
	r := readParams(params, "time_period")
	period := r.period("time_period", 9)
	if r.err != nil {
		return nil, r.err
	}

	return &ema{period: period}, nil
}

func (e *ema) Add(price float64) {
	if e.count < e.period {
		e.count++
		e.value += (price - e.value) / float64(e.count) // running mean: the SMA seed
		return
	}
	e.value += (price - e.value) * 2 / float64(e.period+1)
}

func (e *ema) Value() (float64, bool) {
	return e.value, e.count == e.period
}
