// Package series generates the mock feed's prices: one random walk per symbol
// that is a pure function of (seed, symbol index, tick index). A verifier
// rebuilds every canonical price from the feed's summary (how many ticks each
// symbol sent) instead of reading a log of millions of ticks (SPEC §14.1).
package series

import (
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
)

const (
	// MinCents and MaxCents bound the walk: 1.00 to 99 999.99. The upper bound
	// keeps every price below 100 000, which the uniqueness argument needs.
	MinCents = 100
	MaxCents = 9_999_999
	// MaxTicks is how many ticks a symbol can send: the tick index is written
	// as eight digits, and a ninth would break uniqueness.
	MaxTicks = 100_000_000
	// MaxText is the longest price text: "99999.9999999999".
	MaxText = len("99999.99") + kDigits

	startMin  = 1000    // 10.00
	startMax  = 100_000 // 1000.00
	kDigits   = 8
	tenPow8   = 100_000_000
	tenPow10f = 1e10
)

// Series is the price walk of one symbol. It is not safe for concurrent use.
type Series struct {
	rng   *rand.Rand
	vol   float64
	cents int64 // price of tick k, in cents
	k     int64 // index of the next tick
	text  [MaxText]byte
}

// New starts the walk of symbol i. The generator is rand.NewPCG(seed, i); its
// first draw is the start price, 1000 + Int64N(99001) cents, and every tick
// after that draws one NormFloat64 for the next step.
func New(seed int64, i int, volatility float64) *Series {
	s := &Series{
		rng: rand.New(rand.NewPCG(uint64(seed), uint64(i))),
		vol: volatility,
	}
	s.cents = startMin + s.rng.Int64N(startMax-startMin+1)

	return s
}

// Next returns tick k (counted from 0) and advances the walk: k, the price
// text and the float64 that text parses to. text points into s and is
// overwritten by the next call. Next panics on an exhausted series.
//
// Why every price of a symbol is unique: the text is the exact decimal
// m / 10^10 with m = cents·10^8 + k. As 0 ≤ k < 10^8, k = m mod 10^8, so two
// ticks of one symbol always differ in m and therefore in text. m is below
// 10^15 < 2^53, so float64(m) and 10^10 are exact and their quotient is m/10^10
// rounded once: the same float64 strconv.ParseFloat returns for the text.
// Every price is below 100 000 < 2^17 (cents ≤ 9 999 999), where float64
// values are at most 2^-36 ≈ 1.5·10^-11 apart. Two texts differ by at least
// 10^-10, more than that spacing, so they never round to the same float64.
func (s *Series) Next() (k int64, text []byte, price float64) {
	if s.k >= MaxTicks {
		panic("series: Next on an exhausted series")
	}
	k = s.k
	text = AppendText(s.text[:0], s.cents, k)
	price = Value(s.cents, k)
	s.k++
	s.cents = step(s.cents, s.vol, s.rng.NormFloat64())

	return k, text, price
}

// Sent is the number of ticks Next has returned: the summary's sent[i].
func (s *Series) Sent() int64 { return s.k }

// Exhausted reports that the symbol has sent MaxTicks ticks and must stop.
func (s *Series) Exhausted() bool { return s.k >= MaxTicks }

// step is clamp(cents + round(cents·volatility·z), MinCents, MaxCents). The
// sum is formed in float64, where it is exact while it is inside the clamp
// range, so a huge or NaN step clamps instead of overflowing int64.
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

// AppendText appends the price text of tick k at the given cents: the whole
// part, a dot, two cent digits, then k as eight zero-padded digits.
// AppendText(nil, 10123, 42) is "101.2300000042".
func AppendText(dst []byte, cents, k int64) []byte {
	dst = strconv.AppendInt(dst, cents/100, 10)
	c := cents % 100
	dst = append(dst, '.', byte('0'+c/10), byte('0'+c%10))
	var digits [kDigits]byte
	for j := kDigits - 1; j >= 0; j-- {
		digits[j] = byte('0' + k%10)
		k /= 10
	}

	return append(dst, digits[:]...)
}

// Value is the float64 of the text AppendText writes, without parsing it.
func Value(cents, k int64) float64 {
	return float64(cents*tenPow8+k) / tenPow10f
}

// Tick is one canonical tick as the feed sent it.
type Tick struct {
	K     int64
	Text  string
	Price float64
}

// First rebuilds the first n ticks of symbol i: what the feed sent when its
// summary reports sent[i] = n. n is capped at MaxTicks; the result costs about
// 50 bytes per tick, so a verifier with huge counts should call Next instead.
func First(seed int64, i int, volatility float64, n int64) []Tick {
	n = max(0, min(n, MaxTicks))
	s := New(seed, i, volatility)
	out := make([]Tick, 0, n)
	for range n {
		k, text, price := s.Next()
		out = append(out, Tick{K: k, Text: string(text), Price: price})
	}

	return out
}

// Name is the name of symbol i of n: prefix + (i+1), zero-padded to
// max(4, digits of n). Name("SIM/", 0, 1000) is "SIM/0001".
func Name(prefix string, i, n int) string {
	digits := strconv.Itoa(i + 1)
	pad := max(0, width(n)-len(digits))

	return prefix + strings.Repeat("0", pad) + digits
}

// Index is the inverse of Name: the index of name in a universe of n symbols.
// It accepts only the exact form Name produces.
func Index(prefix, name string, n int) (int, bool) {
	rest, ok := strings.CutPrefix(name, prefix)
	if !ok || len(rest) != width(n) {
		return 0, false
	}
	v := 0
	for _, c := range []byte(rest) {
		if c < '0' || c > '9' || v > n {
			return 0, false
		}
		v = v*10 + int(c-'0')
	}
	if v < 1 || v > n {
		return 0, false
	}

	return v - 1, true
}

func width(n int) int {
	return max(4, len(strconv.Itoa(n)))
}
