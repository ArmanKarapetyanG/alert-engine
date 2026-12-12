package mockfeed

import (
	"fmt"
	"math"
	"sync/atomic"
	"time"
)

// minRateSeconds keeps a rate finite when no time has passed.
const minRateSeconds = 1e-9

type counters struct {
	sent, dup, late, behind, exhausted, skipped atomic.Uint64 // the pump's, published per batch
	ignored, writeErrors                        atomic.Uint64
	drops, connections                          atomic.Uint64
	actualRate, meanTarget                      atomic.Uint64 // float64 bits, ticks/s over the last status interval
}

// Status is the body of GET /status.
// ActualRate and TargetRateMean cover the last status interval, or the whole run without one.
type Status struct {
	Mode              string  `json:"mode"` // synthetic or replay
	UptimeSeconds     float64 `json:"uptime_s"`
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
	conns, symbols := f.registry.usage()
	actual, mean := f.intervalRates(now)
	stats := &f.stats

	return Status{
		Mode:              f.mode(),
		UptimeSeconds:     now.Sub(f.start).Seconds(),
		TargetRate:        f.pump.target(now),
		TargetRateMean:    mean,
		ActualRate:        actual,
		Sent:              stats.sent.Load(),
		Dup:               stats.dup.Load(),
		Late:              stats.late.Load(),
		Behind:            stats.behind.Load(),
		Skipped:           stats.skipped.Load(),
		Drops:             stats.drops.Load(),
		Connections:       stats.connections.Load(),
		ActiveConnections: conns,
		SubscribedSymbols: symbols,
		IgnoredMessages:   stats.ignored.Load(),
		WriteErrors:       stats.writeErrors.Load(),
		Exhausted:         stats.exhausted.Load(),
		Stalled:           f.stalled(now),
		Stalls:            f.stalls(now),
	}
}

func (f *Feed) intervalRates(now time.Time) (actual, mean float64) {
	if f.cfg.StatusEvery == 0 {
		return perSecond(float64(f.stats.sent.Load()), now.Sub(f.start)), f.pump.meanTarget(f.start, now)
	}

	return math.Float64frombits(f.stats.actualRate.Load()), math.Float64frombits(f.stats.meanTarget.Load())
}

func (f *Feed) mode() string {
	if f.cfg.ReplayPath != "" {
		return "replay"
	}

	return "synthetic"
}

func (f *Feed) statusLoop(stop <-chan struct{}) {
	ticker := time.NewTicker(f.cfg.StatusEvery)
	defer ticker.Stop()
	last, lastSent := time.Now(), f.stats.sent.Load()
	for {
		select {
		case <-stop:
			return
		case now := <-ticker.C:
			sent := f.stats.sent.Load()
			f.reportInterval(last, now, sent-lastSent)
			last, lastSent = now, sent
		}
	}
}

// reportInterval uses means over [from, to]: with a profile, the instant rate belongs to another phase.
func (f *Feed) reportInterval(from, to time.Time, sent uint64) {
	actual := float64(sent) / to.Sub(from).Seconds()
	target := f.pump.meanTarget(from, to)
	f.stats.actualRate.Store(math.Float64bits(actual))
	f.stats.meanTarget.Store(math.Float64bits(target))
	s := f.status(to)
	fmt.Fprintf(f.log, "feed: target %.0f/s actual %.0f/s conns %d subscribed %d behind %d skipped %d dup %d late %d drops %d%s\n",
		target, actual, s.ActiveConnections, s.SubscribedSymbols, s.Behind, s.Skipped, s.Dup, s.Late, s.Drops, stalledMark(s.Stalled))
}

func stalledMark(stalled bool) string {
	if stalled {
		return " STALLED"
	}

	return ""
}

func perSecond(n float64, elapsed time.Duration) float64 {
	return n / max(elapsed.Seconds(), minRateSeconds)
}
