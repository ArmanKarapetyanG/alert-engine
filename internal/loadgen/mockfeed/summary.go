package mockfeed

import (
	"encoding/json"
	"fmt"
	"os"
	"time"
)

// Summary is what --summary writes: enough for a verifier to rebuild every canonical tick (series.First).
type Summary struct {
	Seed            int64     `json:"seed"`
	Symbols         int       `json:"symbols"`
	Prefix          string    `json:"prefix"`
	Volatility      float64   `json:"volatility"`
	TSStepSeconds   int64     `json:"ts_step_s"`
	Rate            float64   `json:"rate"`
	Profile         string    `json:"profile"`
	StartedAt       time.Time `json:"started_at"`
	EndedAt         time.Time `json:"ended_at"`
	Sent            []int64   `json:"sent"` // canonical ticks per symbol index; len = symbols
	Dup             uint64    `json:"dup"`
	Late            uint64    `json:"late"`
	Drops           uint64    `json:"drops"`
	Connections     uint64    `json:"connections"`
	Behind          uint64    `json:"behind"`
	IgnoredMessages uint64    `json:"ignored_messages"`
	// Beyond the documented fields.
	Exhausted   uint64 `json:"exhausted"`
	WriteErrors uint64 `json:"write_errors"`
	Skipped     uint64 `json:"skipped"` // frames a connection missed while other subscribers got them
	Stalls      uint64 `json:"stalls"`
	Replay      string `json:"replay,omitempty"`
}

// summary is valid once the pump has stopped.
func (f *Feed) summary(end time.Time) Summary {
	stats := &f.stats
	summary := Summary{
		Seed:            f.cfg.Seed,
		Symbols:         f.universe.size(),
		Prefix:          f.cfg.Prefix,
		Volatility:      f.cfg.Volatility,
		TSStepSeconds:   int64(f.cfg.TSStep / time.Second),
		Rate:            f.cfg.Rate,
		Profile:         f.cfg.Profile.String(),
		StartedAt:       f.start.UTC(),
		EndedAt:         end.UTC(),
		Sent:            f.pump.sentBySymbol(),
		Dup:             stats.dup.Load(),
		Late:            stats.late.Load(),
		Drops:           stats.drops.Load(),
		Connections:     stats.connections.Load(),
		Behind:          stats.behind.Load(),
		IgnoredMessages: stats.ignored.Load(),
		Exhausted:       stats.exhausted.Load(),
		WriteErrors:     stats.writeErrors.Load(),
		Skipped:         stats.skipped.Load(),
		Stalls:          f.stalls(end),
		Replay:          f.cfg.ReplayPath,
	}

	if summary.Replay != "" { // no walk: no prefix, and the pace is the recording's
		summary.Prefix, summary.Rate = "", f.pump.target(f.start)
	}

	return summary
}

// Line is the one-line summary printed at the end of a run.
func (s Summary) Line() string {
	var total int64
	for _, n := range s.Sent {
		total += n
	}
	elapsed := s.EndedAt.Sub(s.StartedAt)

	return fmt.Sprintf("feed: done in %s: sent %d (%.0f/s) dup %d late %d behind %d skipped %d drops %d connections %d ignored %d write_errors %d",
		elapsed.Round(time.Millisecond), total, perSecond(float64(total), elapsed),
		s.Dup, s.Late, s.Behind, s.Skipped, s.Drops, s.Connections, s.IgnoredMessages, s.WriteErrors)
}

// WriteFile stores the summary as one line of JSON: indenting a million sent entries would cost a line each.
func (s Summary) WriteFile(path string) error {
	data, err := json.Marshal(s)
	if err != nil {
		return err
	}

	return os.WriteFile(path, append(data, '\n'), 0o644)
}
