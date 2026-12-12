package indicator

import "net/url"

// roc is the rate of change in percent against the close period candles ago.
type roc struct {
	window *ring // the last period closes before the latest one
	last   float64
	seen   bool
}

func newROC(params url.Values) (Indicator, error) {
	r := readParams(params, "time_period")
	period := r.period("time_period", 9)
	if r.err != nil {
		return nil, r.err
	}

	return &roc{window: newRing(period)}, nil
}

func (s *roc) Add(price float64) {
	if s.seen {
		s.window.push(s.last)
	}
	s.last, s.seen = price, true
}

func (s *roc) Value() (float64, bool) {
	old := s.window.buf[s.window.next] // the oldest close once the ring is full
	if old == 0 {
		return 0, s.window.full() // TA-Lib reports 0 against a zero close
	}
	return (s.last/old - 1) * 100, s.window.full()
}
