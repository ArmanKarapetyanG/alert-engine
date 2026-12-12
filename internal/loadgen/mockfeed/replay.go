package mockfeed

import (
	"math/rand/v2"
	"slices"
	"time"
)

// replayPump loops the recorded frames, their gaps divided by --speed; a stall pauses its clock.
type replayPump struct {
	batcher
	feed      *Feed
	recording *recording
	dirty     *rand.Rand // dup decisions only
	speed     float64
	sent      []int64 // per symbol; len = symbols

	total, dups, behind uint64 // published to Feed.stats per batch
}

func newReplayPump(f *Feed, rec *recording) *replayPump {
	return &replayPump{
		batcher:   batcher{registry: f.registry},
		feed:      f,
		recording: rec,
		dirty:     rand.New(rand.NewPCG(uint64(f.cfg.Seed), dirtyStream)),
		speed:     f.cfg.Speed,
		sent:      make([]int64, len(rec.names)),
	}
}

func (p *replayPump) run(stop <-chan struct{}) {
	ticker := time.NewTicker(wakeInterval)
	defer ticker.Stop()
	start := time.Now()
	last, paused := start, time.Duration(0)
	var next, loop int
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
		case <-p.feed.room:
		}
		now := time.Now()
		if p.feed.stalled(now) {
			paused += now.Sub(last)
			last = now

			continue
		}
		last = now
		pos := time.Duration(float64(now.Sub(start)-paused) * p.speed)
		for p.batch(pos, &next, &loop) == maxBatchTicks {
			select {
			case <-stop:
				return
			default:
			}
		}
	}
}

// batch counts frames that are catchUpWindow late, or that no subscriber could take, as behind.
func (p *replayPump) batch(pos time.Duration, next, loop *int) int {
	lateBy := time.Duration(float64(catchUpWindow) * p.speed)
	handled := 0
	p.registry.mu.Lock()
	p.yielded = false
	for handled < maxBatchTicks && !p.yielded {
		frame := &p.recording.frames[*next]
		due := time.Duration(*loop)*p.recording.cycle + frame.at
		if due > pos {
			break
		}
		switch symbol := int(frame.symbol); {
		case !p.registry.subscribed(symbol):
		case pos-due > lateBy:
			p.behind++
		case p.pick(symbol):
			data := p.recording.data[frame.start:frame.end]
			p.send(data)
			p.sent[symbol]++
			p.total++
			if p.feed.cfg.Dup > 0 && p.dirty.Float64() < p.feed.cfg.Dup {
				p.send(data)
				p.dups++
			}
			p.skipped += uint64(p.missed)
		case p.yielded:
			continue
		case p.missed > 0:
			p.behind++
		}
		handled++
		if *next++; *next == len(p.recording.frames) {
			*next, *loop = 0, *loop+1
		}
	}
	p.release()
	p.registry.mu.Unlock()
	p.publish()

	return handled
}

func (p *replayPump) publish() {
	stats := &p.feed.stats
	stats.sent.Store(p.total)
	stats.dup.Store(p.dups)
	stats.behind.Store(p.behind)
	stats.skipped.Store(p.skipped)
}

func (p *replayPump) target(time.Time) float64 {
	return float64(len(p.recording.frames)) / p.recording.cycle.Seconds() * p.speed
}

// meanTarget is the nominal rate: a replay keeps no schedule of its own.
func (p *replayPump) meanTarget(_, to time.Time) float64 { return p.target(to) }

func (p *replayPump) sentBySymbol() []int64 { return slices.Clone(p.sent) }
