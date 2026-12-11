package profile

import (
	"math"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestParse(t *testing.T) {
	s := time.Second
	tests := []struct {
		text string
		want []Segment
		err  string
	}{
		{text: "", want: nil},
		{text: "   ", want: nil},
		{text: "30s@1x", want: []Segment{{30 * s, 1}}},
		{text: "30s@1x,10s@50x,20s@1x,5s@200x", want: []Segment{{30 * s, 1}, {10 * s, 50}, {20 * s, 1}, {5 * s, 200}}},
		{text: "10s@50", want: []Segment{{10 * s, 50}}},
		{text: "1m@0.5x", want: []Segment{{time.Minute, 0.5}}},
		{text: "1m30s@0x", want: []Segment{{90 * s, 0}}},
		{text: "250ms@2x", want: []Segment{{250 * time.Millisecond, 2}}},
		{text: " 1s@2x , 2s @ 3x ", want: []Segment{{s, 2}, {2 * s, 3}}},
		{text: "1s@10000x", want: []Segment{{s, 10000}}},
		{text: "30s", err: "want <duration>@<multiplier>"},
		{text: "@1x", err: "time: invalid duration"},
		{text: "0s@1x", err: "duration must be positive"},
		{text: "-1s@1x", err: "duration must be positive"},
		{text: "1s@-1x", err: "outside [0, 10000]"},
		{text: "1s@10001x", err: "outside [0, 10000]"},
		{text: "1s@x", err: "bad multiplier"},
		{text: "1s@1xx", err: "bad multiplier"},
		{text: "1s@NaN", err: "bad multiplier"},
		{text: "1s@Infx", err: "bad multiplier"},
		{text: "1s@1x,", err: "segment 2"},
		{text: "abc@1x", err: "time: invalid duration"},
		{text: "1s@1x@2x", err: "bad multiplier"},
		{text: strings.Repeat("1s@1x,", 256) + "1s@1x", err: "at most 256"},
		{text: "2000000h@1x,2000000h@1x,2000000h@1x,2000000h@1x,2000000h@1x", err: "overflows"},
	}
	for _, tt := range tests {
		p, err := Parse(tt.text)
		if tt.err != "" {
			if err == nil || !strings.Contains(err.Error(), tt.err) {
				t.Errorf("Parse(%q) error = %v, want it to contain %q", tt.text, err, tt.err)
			}
			continue
		}
		if err != nil {
			t.Errorf("Parse(%q): %v", tt.text, err)
			continue
		}
		if !slices.Equal(p.Segments(), tt.want) {
			t.Errorf("Parse(%q) = %v, want %v", tt.text, p.Segments(), tt.want)
		}
	}
}

func TestAtIsCyclic(t *testing.T) {
	p, err := Parse("30s@1x,10s@50x,20s@1x,5s@200x")
	if err != nil {
		t.Fatal(err)
	}
	ms := time.Millisecond
	tests := []struct {
		at   time.Duration
		want float64
	}{
		{0, 1}, {29999 * ms, 1}, {30 * time.Second, 50}, {39999 * ms, 50},
		{40 * time.Second, 1}, {59999 * ms, 1}, {60 * time.Second, 200}, {64999 * ms, 200},
		{65 * time.Second, 1}, {95 * time.Second, 50}, {65*time.Second*1000 + 61*time.Second, 200},
	}
	for _, tt := range tests {
		if got := p.At(tt.at); got != tt.want {
			t.Errorf("At(%v) = %v, want %v", tt.at, got, tt.want)
		}
	}
	if p.Max() != 200 || p.String() != "30s@1x,10s@50x,20s@1x,5s@200x" {
		t.Errorf("Max() = %v, String() = %q", p.Max(), p.String())
	}
}

func TestIntegral(t *testing.T) {
	p, err := Parse("500ms@1x,500ms@4x")
	if err != nil {
		t.Fatal(err)
	}
	ms := time.Millisecond
	tests := []struct {
		p    Profile
		at   time.Duration
		want float64 // multiplier-seconds
	}{
		{p, 0, 0}, {p, -time.Second, 0},
		{p, 250 * ms, 0.25}, {p, 500 * ms, 0.5}, {p, 750 * ms, 1.5}, {p, time.Second, 2.5},
		{p, 1250 * ms, 2.75}, {p, 10*time.Second + 600*ms, 25 + 0.5 + 0.4},
		{Profile{}, 1500 * ms, 1.5}, {Profile{}, -ms, 0},
	}
	for _, tt := range tests {
		if got := tt.p.Integral(tt.at); math.Abs(got-tt.want) > 1e-9 {
			t.Errorf("%q Integral(%v) = %v, want %v", tt.p.String(), tt.at, got, tt.want)
		}
	}
	// Over any whole period the mean is the schedule's mean, 2.5x here.
	for _, from := range []time.Duration{0, 130 * ms, 499 * ms, 7*time.Second + 900*ms} {
		if mean := p.Integral(from+time.Second) - p.Integral(from); math.Abs(mean-2.5) > 1e-9 {
			t.Errorf("mean over [%v, +1s] = %v, want 2.5", from, mean)
		}
	}
}

func TestConstantProfile(t *testing.T) {
	var p Profile
	for _, at := range []time.Duration{0, time.Hour, -time.Second} {
		if p.At(at) != 1 {
			t.Errorf("zero profile At(%v) = %v, want 1", at, p.At(at))
		}
	}
	if p.Max() != 1 || p.String() != "" {
		t.Errorf("zero profile Max() = %v, String() = %q", p.Max(), p.String())
	}
}
