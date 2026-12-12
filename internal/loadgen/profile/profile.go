// Package profile parses the mock feed's rate schedule: segments of
// (duration, multiplier) that repeat until the run ends (SPEC §14.1).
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
	// MaxMultiplier keeps rate × multiplier far from float64 trouble.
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
	segments []Segment     // len ≤ MaxSegments
	period   time.Duration // sum of the segments' durations
	text     string
}

// Parse reads "<duration>@<multiplier>,..." with Go durations and multipliers
// written 50x, 50 or 0.5x; an empty string is the constant rate.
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
	for i, part := range parts {
		segment, err := parseSegment(strings.TrimSpace(part))
		if err != nil {
			return Profile{}, fmt.Errorf("profile segment %d %q: %w", i+1, part, err)
		}
		if p.period+segment.Duration < p.period {
			return Profile{}, errors.New("profile: total duration overflows")
		}
		p.period += segment.Duration
		p.segments = append(p.segments, segment)
	}

	return p, nil
}

func parseSegment(text string) (Segment, error) {
	durationText, multiplierText, ok := strings.Cut(text, "@")
	if !ok {
		return Segment{}, errors.New("want <duration>@<multiplier>")
	}
	duration, err := parseDuration(strings.TrimSpace(durationText))
	if err != nil {
		return Segment{}, err
	}
	multiplier, err := parseMultiplier(strings.TrimSpace(multiplierText))
	if err != nil {
		return Segment{}, err
	}

	return Segment{Duration: duration, Multiplier: multiplier}, nil
}

func parseDuration(text string) (time.Duration, error) {
	duration, err := time.ParseDuration(text)
	if err != nil {
		return 0, err
	}
	if duration <= 0 {
		return 0, errors.New("duration must be positive")
	}

	return duration, nil
}

func parseMultiplier(text string) (float64, error) {
	multiplier, err := strconv.ParseFloat(strings.TrimSuffix(text, "x"), 64)
	if err != nil || math.IsNaN(multiplier) || math.IsInf(multiplier, 0) {
		return 0, fmt.Errorf("bad multiplier %q", text)
	}
	if multiplier < 0 || multiplier > MaxMultiplier {
		return 0, fmt.Errorf("multiplier %v outside [0, %d]", multiplier, MaxMultiplier)
	}

	return multiplier, nil
}

// Integral is the multiplier integrated over the first elapsed of the run, in
// seconds at multiplier 1.
func (p Profile) Integral(elapsed time.Duration) float64 {
	if elapsed <= 0 {
		return 0
	}
	if len(p.segments) == 0 {
		return elapsed.Seconds()
	}
	cycles := elapsed / p.period
	rest := elapsed - cycles*p.period
	var cycleArea, restArea float64
	for _, s := range p.segments {
		cycleArea += s.Duration.Seconds() * s.Multiplier
		covered := min(rest, s.Duration)
		restArea += covered.Seconds() * s.Multiplier
		rest -= covered
	}

	return float64(cycles)*cycleArea + restArea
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
