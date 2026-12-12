package httpx

import (
	"testing"
	"time"
)

func TestFormatTime(t *testing.T) {
	moscow := time.FixedZone("MSK", 3*60*60)
	tests := []struct {
		name string
		in   time.Time
		want string
	}{
		{"whole second", time.Date(2026, 12, 12, 9, 30, 0, 0, time.UTC), "2026-12-12T09:30:00.000Z"},
		{"milliseconds", time.Date(2026, 12, 12, 9, 30, 0, 120_000_000, time.UTC), "2026-12-12T09:30:00.120Z"},
		{"microseconds", time.Date(2026, 12, 12, 9, 30, 0, 120_500_000, time.UTC), "2026-12-12T09:30:00.120500Z"},
		{"nanoseconds are cut to microseconds", time.Date(2026, 12, 12, 9, 30, 0, 1_234_567, time.UTC), "2026-12-12T09:30:00.001234Z"},
		{"other zone becomes UTC", time.Date(2026, 12, 12, 12, 30, 0, 5_000_000, moscow), "2026-12-12T09:30:00.005Z"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := FormatTime(tt.in); got != tt.want {
				t.Errorf("FormatTime() = %q, want %q", got, tt.want)
			}
		})
	}
}
