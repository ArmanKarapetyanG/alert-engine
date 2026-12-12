package indicator

import "net/url"

// rsi is the relative strength index with Wilder smoothing: the first average
// gain and loss are the means of the first period changes.
type rsi struct {
	period     int
	count      int // closes seen, saturating at period+1
	prev       float64
	gain, loss float64
}

func newRSI(params url.Values) (Indicator, error) {
	r := readParams(params, "time_period")
	period := r.period("time_period", 14)
	if r.err != nil {
		return nil, r.err
	}

	return &rsi{period: period}, nil
}

func (s *rsi) Add(price float64) {
	change := price - s.prev
	s.prev = price
	gain, loss := max(change, 0), max(-change, 0)

	switch {
	case s.count == 0:
		s.count++
	case s.count <= s.period:
		s.gain += (gain - s.gain) / float64(s.count)
		s.loss += (loss - s.loss) / float64(s.count)
		s.count++
	default:
		n := float64(s.period)
		s.gain = (s.gain*(n-1) + gain) / n
		s.loss = (s.loss*(n-1) + loss) / n
	}
}

func (s *rsi) Value() (float64, bool) {
	if s.gain+s.loss == 0 {
		return 0, s.count > s.period // TA-Lib reports 0 for a flat window
	}
	return 100 * s.gain / (s.gain + s.loss), s.count > s.period
}
