package series

import (
	"fmt"
	"math"
	"math/rand/v2"
	"strconv"
	"testing"
	"time"
)

func TestAppendText(t *testing.T) {
	tests := []struct {
		cents, k int64
		want     string
	}{
		{10123, 42, "101.2300000042"},
		{MinCents, 0, "1.0000000000"},
		{MaxCents, MaxTicks - 1, "99999.9999999999"},
		{1005, 7, "10.0500000007"},
		{100000, 12345678, "1000.0012345678"},
		{1099, 99999999, "10.9999999999"},
	}
	for _, tt := range tests {
		if got := string(AppendText(nil, tt.cents, tt.k)); got != tt.want {
			t.Errorf("AppendText(%d, %d) = %q, want %q", tt.cents, tt.k, got, tt.want)
		}
	}
}

// Value must be the float64 a JSON decoder gets from the text, or a verifier
// that compares floats would disagree with the feed.
func TestValueIsParsedText(t *testing.T) {
	seed := time.Now().UnixNano()
	t.Logf("seed %d", seed)
	r := rand.New(rand.NewPCG(uint64(seed), 0))
	check := func(cents, k int64) {
		text := AppendText(nil, cents, k)
		want, err := strconv.ParseFloat(string(text), 64)
		if err != nil {
			t.Fatal(err)
		}
		if got := Value(cents, k); got != want {
			t.Fatalf("Value(%d, %d) = %v, ParseFloat(%s) = %v", cents, k, got, text, want)
		}
	}
	for _, cents := range []int64{MinCents, MinCents + 1, 10123, MaxCents - 1, MaxCents} {
		for _, k := range []int64{0, 1, 9_999_999, MaxTicks - 2, MaxTicks - 1} {
			check(cents, k)
		}
	}
	for range 200_000 {
		check(MinCents+r.Int64N(MaxCents-MinCents+1), r.Int64N(MaxTicks))
	}
}

// Neighbouring values of m = cents·10^8 + k are 10^-10 apart; they must stay
// distinct as float64 up to the largest price, where the spacing is widest.
func TestNeighboursAreDistinctFloats(t *testing.T) {
	edges := [][2]int64{
		{MinCents, 0}, {MinCents, MaxTicks - 1},
		{6_553_599, MaxTicks - 2}, {6_553_600, 0}, // around 2^16 = 65536.00
		{MaxCents - 1, MaxTicks - 1}, {MaxCents, MaxTicks - 2},
	}
	for _, e := range edges {
		cents, k := e[0], e[1]
		a := Value(cents, k)
		nextCents, nextK := cents, k+1
		if nextK == MaxTicks {
			nextCents, nextK = cents+1, 0
		}
		if b := Value(nextCents, nextK); !(a < b) {
			t.Errorf("Value(%d,%d) = %v is not below Value(%d,%d) = %v", cents, k, a, nextCents, nextK, b)
		}
	}
	if top := Value(MaxCents, MaxTicks-1); top >= 100_000 {
		t.Fatalf("largest price %v is not below 100000", top)
	}
}

// reference is the walk exactly as the brief states it, written without the
// package's helpers: integer clamp, fmt for the text.
func reference(seed int64, i int, vol float64, n int) []string {
	r := rand.New(rand.NewPCG(uint64(seed), uint64(i)))
	w := 1000 + r.Int64N(99001)
	out := make([]string, 0, n)
	for k := range n {
		out = append(out, fmt.Sprintf("%d.%02d%08d", w/100, w%100, k))
		w = min(max(w+int64(math.Round(float64(w)*vol*r.NormFloat64())), 100), 9999999)
	}

	return out
}

func TestDeterministicWalk(t *testing.T) {
	tests := []struct {
		seed int64
		i    int
		vol  float64
	}{
		{1, 0, 0.0005}, {1, 1, 0.0005}, {42, 999, 0.0005}, {-7, 3, 0}, {5, 2, 0.5},
	}
	for _, tt := range tests {
		want := reference(tt.seed, tt.i, tt.vol, 5000)
		s := New(tt.seed, tt.i, tt.vol)
		for k, w := range want {
			gk, text, price := s.Next()
			if gk != int64(k) || string(text) != w {
				t.Fatalf("seed %d i %d: tick %d = (%d, %s), want %s", tt.seed, tt.i, k, gk, text, w)
			}
			if p, _ := strconv.ParseFloat(w, 64); p != price {
				t.Fatalf("tick %d price %v, want %v", k, price, p)
			}
		}
		if s.Sent() != int64(len(want)) {
			t.Fatalf("Sent() = %d, want %d", s.Sent(), len(want))
		}
	}
	if a, b := reference(1, 0, 0.0005, 3), reference(1, 1, 0.0005, 3); a[0] == b[0] && a[1] == b[1] {
		t.Fatalf("symbols 0 and 1 walk alike: %v %v", a, b)
	}
}

func TestPricesUniqueAndClamped(t *testing.T) {
	for _, vol := range []float64{0, 0.0005, 0.3} { // 0.3 hits both clamps
		s := New(9, 4, vol)
		texts := make(map[string]struct{}, 100_000)
		prices := make(map[float64]struct{}, 100_000)
		for range 100_000 {
			_, text, price := s.Next()
			if s.cents < MinCents || s.cents > MaxCents {
				t.Fatalf("vol %v: cents %d outside the clamp", vol, s.cents)
			}
			texts[string(text)] = struct{}{}
			prices[price] = struct{}{}
		}
		if len(texts) != 100_000 || len(prices) != 100_000 {
			t.Fatalf("vol %v: %d distinct texts, %d distinct prices of 100000", vol, len(texts), len(prices))
		}
	}
}

func TestStepClamps(t *testing.T) {
	tests := []struct {
		cents   int64
		vol, z  float64
		want    int64
		comment string
	}{
		{10000, 0.0005, 1, 10005, "plain step"},
		{10000, 0.0005, -1, 9995, "down"},
		{10001, 0.0005, 1, 10006, "5.0005 rounds to 5"},
		{150, 1, -5, MinCents, "floor"},
		{MaxCents - 10, 1, 5, MaxCents, "ceiling"},
		{10000, math.Inf(1), 1, MaxCents, "infinite step"},
		{10000, math.NaN(), 1, MinCents, "NaN step"},
	}
	for _, tt := range tests {
		if got := step(tt.cents, tt.vol, tt.z); got != tt.want {
			t.Errorf("%s: step(%d, %v, %v) = %d, want %d", tt.comment, tt.cents, tt.vol, tt.z, got, tt.want)
		}
	}
}

func TestExhaustion(t *testing.T) {
	s := New(1, 0, 0.0005)
	s.k = MaxTicks - 1
	k, text, _ := s.Next()
	if k != MaxTicks-1 || string(text[len(text)-8:]) != "99999999" {
		t.Fatalf("last tick = %d %s", k, text)
	}
	if !s.Exhausted() || s.Sent() != MaxTicks {
		t.Fatalf("Exhausted() = %v, Sent() = %d after the last tick", s.Exhausted(), s.Sent())
	}
	defer func() {
		if recover() == nil {
			t.Fatal("Next on an exhausted series did not panic")
		}
	}()
	s.Next()
}

func TestFirstReplaysNext(t *testing.T) {
	ticks := First(3, 7, 0.001, 1000)
	s := New(3, 7, 0.001)
	for _, want := range ticks {
		k, text, price := s.Next()
		if k != want.K || string(text) != want.Text || price != want.Price {
			t.Fatalf("tick %d: (%d %s %v) != %+v", want.K, k, text, price, want)
		}
	}
	if len(ticks) != 1000 || len(First(3, 7, 0.001, 0)) != 0 {
		t.Fatalf("First returned %d ticks", len(ticks))
	}
}

func TestNameAndIndex(t *testing.T) {
	tests := []struct {
		prefix string
		i, n   int
		want   string
	}{
		{"SIM/", 0, 1000, "SIM/0001"},
		{"SIM/", 999, 1000, "SIM/1000"},
		{"SIM/", 0, 1, "SIM/0001"},
		{"SIM/", 9998, 9999, "SIM/9999"},
		{"SIM/", 0, 10000, "SIM/00001"},
		{"SIM42/", 41, 1_000_000, "SIM42/0000042"},
		{"", 6, 10, "0007"},
	}
	for _, tt := range tests {
		got := Name(tt.prefix, tt.i, tt.n)
		if got != tt.want {
			t.Errorf("Name(%q, %d, %d) = %q, want %q", tt.prefix, tt.i, tt.n, got, tt.want)
		}
		if i, ok := Index(tt.prefix, got, tt.n); !ok || i != tt.i {
			t.Errorf("Index(%q, %q, %d) = %d, %v", tt.prefix, got, tt.n, i, ok)
		}
	}
	for _, name := range []string{"SIM/0000", "SIM/1001", "SIM/001", "SIM/00001", "SIM/00a1", "sim/0001", "SIM/-001", "BTC/USD", ""} {
		if i, ok := Index("SIM/", name, 1000); ok {
			t.Errorf("Index(%q) = %d, want not found", name, i)
		}
	}
}

func BenchmarkNext(b *testing.B) {
	s := New(1, 0, 0.0005)
	b.ReportAllocs()
	for b.Loop() {
		if s.Exhausted() {
			s.k = 0
		}
		s.Next()
	}
}
