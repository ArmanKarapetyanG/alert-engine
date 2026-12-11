package mockfeed

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"sync/atomic"
	"time"
)

// counters are the live totals, written by the pump, the read loops and the
// drop timer, read by /status and the status line.
type counters struct {
	sent, dup, late, behind, exhausted, skipped atomic.Uint64 // the pump's, published per batch
	ignored, writeErrors                        atomic.Uint64
	drops, connections                          atomic.Uint64
	actualRate, meanTarget                      atomic.Uint64 // float64 bits, ticks/s over the last status interval
}

// Status is the body of GET /status. TargetRate is the rate asked for at
// this instant; ActualRate and TargetRateMean cover the same interval (the
// last status line's, or the whole run without one), so they compare.
type Status struct {
	Mode              string  `json:"mode"` // synthetic or replay
	UptimeS           float64 `json:"uptime_s"`
	TargetRate        float64 `json:"target_rate"`
	TargetRateMean    float64 `json:"target_rate_mean"`
	ActualRate        float64 `json:"actual_rate"`
	Sent              uint64  `json:"sent"`
	Dup               uint64  `json:"dup"`
	Late              uint64  `json:"late"`
	Behind            uint64  `json:"behind"`
	Skipped           uint64  `json:"skipped"`
	Drops             uint64  `json:"drops"`
	Connections       uint64  `json:"connections"`
	ActiveConnections int     `json:"active_connections"`
	SubscribedSymbols int     `json:"subscribed_symbols"`
	IgnoredMessages   uint64  `json:"ignored_messages"`
	WriteErrors       uint64  `json:"write_errors"`
	Exhausted         uint64  `json:"exhausted"`
	Stalled           bool    `json:"stalled"`
	Stalls            uint64  `json:"stalls"`
}

func (f *Feed) status(now time.Time) Status {
	conns, symbols := f.reg.usage()
	st := &f.stats
	actual := math.Float64frombits(st.actualRate.Load())
	mean := math.Float64frombits(st.meanTarget.Load())
	if f.cfg.StatusEvery == 0 { // no status interval: average over the run
		actual = float64(st.sent.Load()) / max(now.Sub(f.start).Seconds(), 1e-9)
		mean = f.pump.meanTarget(f.start, now)
	}
	mode := "synthetic"
	if f.cfg.ReplayPath != "" {
		mode = "replay"
	}

	return Status{
		Mode:              mode,
		UptimeS:           now.Sub(f.start).Seconds(),
		TargetRate:        f.targetRate(now),
		TargetRateMean:    mean,
		ActualRate:        actual,
		Sent:              st.sent.Load(),
		Dup:               st.dup.Load(),
		Late:              st.late.Load(),
		Behind:            st.behind.Load(),
		Skipped:           st.skipped.Load(),
		Drops:             st.drops.Load(),
		Connections:       st.connections.Load(),
		ActiveConnections: conns,
		SubscribedSymbols: symbols,
		IgnoredMessages:   st.ignored.Load(),
		WriteErrors:       st.writeErrors.Load(),
		Exhausted:         st.exhausted.Load(),
		Stalled:           f.stalled(now),
		Stalls:            f.stalls(now),
	}
}

// statusLoop prints a line every StatusEvery while the feed runs. Target
// and actual are both means over the interval since the last line: with a
// profile, the rate at the instant of printing belongs to another phase than
// most of the ticks counted.
func (f *Feed) statusLoop(stop <-chan struct{}) {
	t := time.NewTicker(f.cfg.StatusEvery)
	defer t.Stop()
	last, lastSent := time.Now(), f.stats.sent.Load()
	for {
		select {
		case <-stop:
			return
		case now := <-t.C:
			sent := f.stats.sent.Load()
			actual := float64(sent-lastSent) / now.Sub(last).Seconds()
			target := f.pump.meanTarget(last, now)
			f.stats.actualRate.Store(math.Float64bits(actual))
			f.stats.meanTarget.Store(math.Float64bits(target))
			last, lastSent = now, sent
			s := f.status(now)
			fmt.Fprintf(f.log, "feed: target %.0f/s actual %.0f/s conns %d subscribed %d behind %d skipped %d dup %d late %d drops %d%s\n",
				target, actual, s.ActiveConnections, s.SubscribedSymbols, s.Behind, s.Skipped, s.Dup, s.Late, s.Drops, stalledMark(s.Stalled))
		}
	}
}

func stalledMark(stalled bool) string {
	if stalled {
		return " STALLED"
	}

	return ""
}

// Summary is what --summary writes at the end of a run: enough for a
// verifier to rebuild every canonical tick (series.First with seed, index
// and sent[i]) and to know how dirty the run was.
type Summary struct {
	Seed            int64     `json:"seed"`
	Symbols         int       `json:"symbols"`
	Prefix          string    `json:"prefix"`
	Volatility      float64   `json:"volatility"`
	TSStepS         int64     `json:"ts_step_s"`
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
	// Beyond the documented fields. Skipped counts frames a connection
	// missed because its queue was full while other subscribers got them:
	// with one subscriber a slow client shows up as behind instead.
	Exhausted   uint64 `json:"exhausted"`
	WriteErrors uint64 `json:"write_errors"`
	Skipped     uint64 `json:"skipped"`
	Stalls      uint64 `json:"stalls"`
	Replay      string `json:"replay,omitempty"`
}

// summary is valid once the pump has stopped.
func (f *Feed) summary(end time.Time) Summary {
	st := &f.stats
	sum := Summary{
		Seed:            f.cfg.Seed,
		Symbols:         f.uni.size(),
		Prefix:          f.cfg.Prefix,
		Volatility:      f.cfg.Volatility,
		TSStepS:         int64(f.cfg.TSStep / time.Second),
		Rate:            f.cfg.Rate,
		Profile:         f.cfg.Profile.String(),
		StartedAt:       f.start.UTC(),
		EndedAt:         end.UTC(),
		Sent:            f.pump.sentBySymbol(),
		Dup:             st.dup.Load(),
		Late:            st.late.Load(),
		Drops:           st.drops.Load(),
		Connections:     st.connections.Load(),
		Behind:          st.behind.Load(),
		IgnoredMessages: st.ignored.Load(),
		Exhausted:       st.exhausted.Load(),
		WriteErrors:     st.writeErrors.Load(),
		Skipped:         st.skipped.Load(),
		Stalls:          f.stalls(end),
		Replay:          f.cfg.ReplayPath,
	}
	if sum.Replay != "" { // no walk: no prefix, and the pace is the recording's
		sum.Prefix, sum.Rate = "", f.pump.target(f.start)
	}

	return sum
}

// Line is the one-line summary printed at the end of a run.
func (s Summary) Line() string {
	var total int64
	for _, n := range s.Sent {
		total += n
	}
	elapsed := s.EndedAt.Sub(s.StartedAt)

	return fmt.Sprintf("feed: done in %s: sent %d (%.0f/s) dup %d late %d behind %d skipped %d drops %d connections %d ignored %d write_errors %d",
		elapsed.Round(time.Millisecond), total, float64(total)/max(elapsed.Seconds(), 1e-9),
		s.Dup, s.Late, s.Behind, s.Skipped, s.Drops, s.Connections, s.IgnoredMessages, s.WriteErrors)
}

// WriteFile stores the summary as one line of JSON: sent has an entry per
// symbol, and indenting a million of them would cost a line each.
func (s Summary) WriteFile(path string) error {
	data, err := json.Marshal(s)
	if err != nil {
		return err
	}

	return os.WriteFile(path, append(data, '\n'), 0o644)
}
