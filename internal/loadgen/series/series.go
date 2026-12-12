// Package series generates the mock feed's prices: one random walk per symbol
// that is a pure function of (seed, symbol index, tick index), so a verifier
// rebuilds every canonical price from the feed's summary (SPEC §14.1).
package series

import (
	"math"
	"math/rand/v2"
	"strconv"
)

const (
	// MinCents and MaxCents bound the walk: 1.00 to 99 999.99.
	MinCents = 100
	MaxCents = 9_999_999
	// MaxTicks is how many ticks a symbol can send: the tick index has eight digits.
	MaxTicks = 100_000_000
	// MaxTextLen is the length of the longest price text, "99999.9999999999".
	MaxTextLen = len("99999.99") + tickDigits

	minStartCents = 1000
	maxStartCents = 100_000

	// A price text is the fraction m / priceScale with m = cents·centScale + k.
	tickDigits = 8
	centScale  = 100_000_000 // 10^tickDigits
	priceScale = 100 * centScale
)

// Series is the price walk of one symbol. It is not safe for concurrent use.
type Series struct {
	rng        *rand.Rand
	volatility float64
	cents      int64
	sent       int64
	text       [MaxTextLen]byte // backs the text Next returns
}

// Tick is one canonical tick as the feed sent it.
type Tick struct {
	K     int64
	Text  string
	Price float64
}

// New starts the walk of symbol i.
func New(seed int64, i int, volatility float64) *Series {
	rng := rand.New(rand.NewPCG(uint64(seed), uint64(i)))

	return &Series{
		rng:        rng,
		volatility: volatility,
		cents:      minStartCents + rng.Int64N(maxStartCents-minStartCents+1),
	}
}

// Next returns tick k (counted from 0), its price text and the float64 that
// text parses to, and advances the walk. text is overwritten by the next
// call; Next panics on an exhausted series. Every price of a symbol is unique
// as text and as float64: below 100 000 float64 values are under 10^-10 apart.
func (s *Series) Next() (k int64, text []byte, price float64) {
	if s.sent >= MaxTicks {
		panic("series: Next on an exhausted series")
	}

	k = s.sent
	text = AppendText(s.text[:0], s.cents, k)
	price = Value(s.cents, k)

	s.sent++
	s.cents = step(s.cents, s.volatility, s.rng.NormFloat64())

	return k, text, price
}

// Sent is the number of ticks Next has returned: the summary's sent[i].
func (s *Series) Sent() int64 { return s.sent }

// Exhausted reports that the symbol has sent MaxTicks ticks and must stop.
func (s *Series) Exhausted() bool { return s.sent >= MaxTicks }

// First rebuilds the first n ticks of symbol i, with n capped at MaxTicks.
func First(seed int64, i int, volatility float64, n int64) []Tick {
	n = max(0, min(n, MaxTicks))
	s := New(seed, i, volatility)

	ticks := make([]Tick, 0, n)
	for range n {
		k, text, price := s.Next()
		ticks = append(ticks, Tick{K: k, Text: string(text), Price: price})
	}

	return ticks
}

// AppendText appends the price text of tick k at the given cents:
// AppendText(nil, 10123, 42) is "101.2300000042".
func AppendText(dst []byte, cents, k int64) []byte {
	dst = strconv.AppendInt(dst, cents/100, 10)
	c := cents % 100
	dst = append(dst, '.', byte('0'+c/10), byte('0'+c%10))

	var digits [tickDigits]byte
	for j := tickDigits - 1; j >= 0; j-- {
		digits[j] = byte('0' + k%10)
		k /= 10
	}

	return append(dst, digits[:]...)
}

// Value is the float64 of the text AppendText writes, without parsing it:
// m is below 2^53, so the quotient is rounded once, as strconv.ParseFloat does.
func Value(cents, k int64) float64 {
	return float64(cents*centScale+k) / priceScale
}

// The sum is formed in float64, so a huge or NaN step clamps instead of overflowing int64.
func step(cents int64, volatility, z float64) int64 {
	next := float64(cents) + math.Round(float64(cents)*volatility*z)
	switch {
	case !(next >= MinCents): // also catches NaN
		return MinCents
	case next > MaxCents:
		return MaxCents
	}

	return int64(next)
}
