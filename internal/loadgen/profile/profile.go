// Package profile parses the mock feed's rate schedule: segments of
// (duration, multiplier) that repeat until the run ends, so one flag describes
// bursts and lulls such as "30s@1x,10s@50x,20s@1x,5s@200x" (SPEC §14.1).
package profile

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

const (
	// MaxSegments bounds the schedule; At scans it on every pump wake-up.
	MaxSegments = 256
	// MaxMultiplier keeps rate × multiplier far from float64 trouble and from
	// rates no loopback socket could carry anyway.
	MaxMultiplier = 10_000
)

// Segment is one step of the schedule.
type Segment struct {
	Duration   time.Duration
	Multiplier float64
}

// Profile is a cyclic schedule of rate multipliers. The zero value is the
// constant rate: multiplier 1 at all times.
type Profile struct {
	segments []Segment // len ≤ MaxSegments
	period   time.Duration
	text     string
}

// Parse reads "<duration>@<multiplier>,..." where a duration is Go syntax and
// a multiplier is written 50x, 50 or 0.5x. Durations must be positive and
// multipliers non-negative; an empty string is the constant rate.
func Parse(text string) (Profile, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return Profile{}, nil
	}
	parts := strings.Split(text, ",")
	if len(parts) > MaxSegments {
		return Profile{}, fmt.Errorf("profile: %d segments, at most %d", len(parts), MaxSegments)
	}
	p := Profile{segments: make([]Segment, 0, len(parts)), text: text}
	for n, part := range parts {
		seg, err := parseSegment(strings.TrimSpace(part))
		if err != nil {
			return Profile{}, fmt.Errorf("profile segment %d %q: %w", n+1, part, err)
		}
		if p.period+seg.Duration < p.period {
			return Profile{}, errors.New("profile: total duration overflows")
		}
		p.period += seg.Duration
		p.segments = append(p.segments, seg)
	}

	return p, nil
}

func parseSegment(part string) (Segment, error) {
	durText, multText, ok := strings.Cut(part, "@")
	if !ok {
		return Segment{}, errors.New("want <duration>@<multiplier>")
	}
	d, err := time.ParseDuration(strings.TrimSpace(durText))
	if err != nil {
		return Segment{}, err
	}
	if d <= 0 {
		return Segment{}, errors.New("duration must be positive")
	}
	multText = strings.TrimSpace(multText)
	m, err := strconv.ParseFloat(strings.TrimSuffix(multText, "x"), 64)
	if err != nil || math.IsNaN(m) || math.IsInf(m, 0) {
		return Segment{}, fmt.Errorf("bad multiplier %q", multText)
	}
	if m < 0 || m > MaxMultiplier {
		return Segment{}, fmt.Errorf("multiplier %v outside [0, %d]", m, MaxMultiplier)
	}

	return Segment{Duration: d, Multiplier: m}, nil
}

// Integral is the multiplier integrated over the first elapsed of the run, in
// seconds at multiplier 1: rate × (Integral(b) − Integral(a)) is the number
// of ticks the schedule asks for between a and b. It is 0 for elapsed ≤ 0.
func (p Profile) Integral(elapsed time.Duration) float64 {
	if elapsed <= 0 {
		return 0
	}
	if len(p.segments) == 0 {
		return elapsed.Seconds()
	}
	cycles := elapsed / p.period
	var cycle, sum float64
	rest := elapsed - cycles*p.period
	for _, s := range p.segments {
		cycle += s.Duration.Seconds() * s.Multiplier
		in := min(rest, s.Duration)
		sum += in.Seconds() * s.Multiplier
		rest -= in
	}

	return float64(cycles)*cycle + sum
}

// At is the multiplier in force after elapsed time since the run started.
func (p Profile) At(elapsed time.Duration) float64 {
	if len(p.segments) == 0 {
		return 1
	}
	t := elapsed % p.period
	if t < 0 {
		t += p.period
	}
	for _, s := range p.segments {
		if t < s.Duration {
			return s.Multiplier
		}
		t -= s.Duration
	}

	return p.segments[len(p.segments)-1].Multiplier
}

// Max is the largest multiplier of the schedule: the peak rate is rate × Max.
func (p Profile) Max() float64 {
	if len(p.segments) == 0 {
		return 1
	}
	peak := 0.0
	for _, s := range p.segments {
		peak = max(peak, s.Multiplier)
	}

	return peak
}

// Segments returns a copy of the schedule.
func (p Profile) Segments() []Segment {
	return append([]Segment(nil), p.segments...)
}

// String is the schedule as it was written; empty for the constant rate.
func (p Profile) String() string { return p.text }
