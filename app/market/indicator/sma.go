package indicator

import "net/url"

// sma is the simple moving average of the last period closes.
type sma struct {
	window *ring
	sum    float64
}

func newSMA(params url.Values) (Indicator, error) {
	r := readParams(params, "time_period")
	period := r.period("time_period", 9)
	if r.err != nil {
		return nil, r.err
	}

	return &sma{window: newRing(period)}, nil
}

func (s *sma) Add(price float64) {
	s.sum += price - s.window.push(price)
}

func (s *sma) Value() (float64, bool) {
	return s.sum / float64(len(s.window.buf)), s.window.full()
}
