package indicator

import "net/url"

// macd is one line of MACD as the API computes it. The MACD line is
// EMA(fast) - EMA(slow). Its first value comes slow+signal-2 candles into a
// series; the signal line is an EMA of the MACD line that starts from zero on
// that candle, and the histogram (MACD - signal) is zero on it.
type macd struct {
	fast, slow *ema
	smoothing  float64 // of the signal line: 2/(signal_period+1)
	warmUp     int     // closes needed for the first value
	count      int     // closes seen, saturating at warmUp+1
	line       float64
	signal     float64
	hist       float64
	output     string
}

func newMACD(params url.Values) (Indicator, error) {
	r := readParams(params, "fast_period", "slow_period", "signal_period")
	fast := r.period("fast_period", 12)
	slow := r.period("slow_period", 26)
	signal := r.period("signal_period", 9)
	output := r.choice("output", lines["macd"]...)
	if r.err == nil && fast >= slow {
		r.fail("fast_period: must be less than slow_period, got %d and %d", fast, slow)
	}
	if r.err != nil {
		return nil, r.err
	}

	return &macd{
		fast:      &ema{period: fast},
		slow:      &ema{period: slow},
		smoothing: 2 / float64(signal+1),
		warmUp:    slow + max(signal, 2) - 2, // never before the slow EMA has a value
		output:    output,
	}, nil
}

func (m *macd) Add(price float64) {
	m.fast.Add(price)
	m.slow.Add(price)
	if m.count <= m.warmUp {
		m.count++
	}
	if m.count < m.warmUp {
		return
	}

	m.line = m.fast.value - m.slow.value
	m.signal += (m.line - m.signal) * m.smoothing
	m.hist = m.line - m.signal
	if m.count == m.warmUp {
		m.hist = 0
	}
}

func (m *macd) Value() (float64, bool) {
	ready := m.count >= m.warmUp
	switch m.output {
	case "macd_signal":
		return m.signal, ready
	case "macd_hist":
		return m.hist, ready
	default:
		return m.line, ready
	}
}
