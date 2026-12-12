package mockfeed

import (
	"fmt"
	"math/rand/v2"
	"strconv"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/series"
	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/ws"
)

const (
	// dirtyStream differs from every symbol walk's PCG stream, which is its index.
	dirtyStream = 1 << 63
	// maxLateSteps is how far back a late frame reaches, in timestamp steps (SPEC §14.1).
	maxLateSteps = 3
	// historyLen is a power of two, so an index wraps with historyMask.
	historyLen  = maxLateSteps + 1
	historyMask = historyLen - 1
	frameCap    = 256
)

type synthSymbol struct {
	walk *series.Series
	head []byte // the price event up to the timestamp value, built once
}

type priceText struct {
	size uint8 // bytes of text in use
	text [series.MaxTextLen]byte
}

// synthPump paces canonical ticks round-robin over the symbols that have a subscriber.
type synthPump struct {
	batcher
	feed        *Feed
	symbols     []synthSymbol           // indexed like the universe
	history     [][historyLen]priceText // nil without --late
	dirty       *rand.Rand              // dup and late decisions only
	stepSeconds int64
	maxTicks    int64
	credit      float64 // ticks owed
	behind      float64 // ticks owed but never sent
	frame       []byte
	lateFrame   []byte
	recorded    []tickRecord // len ≤ maxBatchTicks

	sent, dups, lates, exhausted uint64 // published to Feed.stats per batch
}

func newSynthPump(f *Feed) *synthPump {
	cfg, n := f.cfg, f.universe.size()
	p := &synthPump{
		batcher:     batcher{registry: f.registry},
		feed:        f,
		symbols:     make([]synthSymbol, n),
		dirty:       rand.New(rand.NewPCG(uint64(cfg.Seed), dirtyStream)),
		stepSeconds: int64(cfg.TSStep / time.Second),
		maxTicks:    series.MaxTicks,
		frame:       make([]byte, ws.Reserve, frameCap),
		lateFrame:   make([]byte, ws.Reserve, frameCap),
	}

	for i := range p.symbols {
		p.symbols[i] = synthSymbol{
			walk: series.New(cfg.Seed, i, cfg.Volatility),
			head: fmt.Appendf(nil, `{"event":"price","symbol":"%s","exchange":"SIM","type":"Synthetic","timestamp":`, f.universe.names[i]),
		}
	}
	if cfg.Late > 0 {
		p.history = make([][historyLen]priceText, n)
	}

	return p
}

// run wakes every wakeInterval, and as soon as a writer takes a full queue.
func (p *synthPump) run(stop <-chan struct{}) {
	ticker := time.NewTicker(wakeInterval)
	defer ticker.Stop()

	last := time.Now()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
		case <-p.feed.room:
		}

		now := time.Now()
		dt := now.Sub(last)
		last = now
		if p.feed.stalled(now) || p.registry.activeCount.Load() == 0 {
			p.credit = 0 // nothing is owed while nobody listens
			continue
		}

		p.accrue(dt, now)
		for p.credit >= 1 {
			n := min(int(p.credit), maxBatchTicks)
			used, yielded := p.batch(n, now)
			p.credit -= float64(used)
			if yielded {
				break
			}
			if used == 0 {
				p.credit = 0 // no subscribed symbol can tick: nothing is owed
				break
			}

			now = time.Now() // building the batch took time: it is owed too
			p.accrue(now.Sub(last), now)
			last = now

			select {
			case <-stop:
				return
			default:
			}
		}
	}
}

// accrue counts debt beyond catchUpWindow (plus one tick, so slow rates still tick) as behind.
func (p *synthPump) accrue(dt time.Duration, now time.Time) {
	rate := p.target(now)
	p.credit += rate * dt.Seconds()
	if limit := rate*catchUpWindow.Seconds() + 1; p.credit > limit {
		p.behind += p.credit - limit
		p.credit = limit
		p.feed.stats.behind.Store(uint64(p.behind))
	}
}

// batch counts a tick no subscriber could take as behind: a slow client changes no other symbol's rate.
func (p *synthPump) batch(n int, now time.Time) (int, bool) {
	if p.feed.stalled(now) {
		return 0, false
	}

	ts := now.Unix() / p.stepSeconds * p.stepSeconds
	p.registry.mu.Lock()
	p.yielded = false
	sent, owed, idle := 0, 0, 0
	for sent+owed < n && idle < len(p.registry.active) && !p.yielded {
		i := p.registry.next()
		symbol := &p.symbols[i]
		switch {
		case symbol.walk.Sent() >= p.maxTicks:
			idle++
		case p.tick(i, symbol, ts):
			sent++
		case p.yielded:
			p.registry.again()
		case p.missed > 0:
			owed++
		default:
			idle++
		}
	}
	p.release()
	p.registry.mu.Unlock()

	if p.feed.recorder != nil && len(p.recorded) > 0 {
		p.feed.recorder.write(p.feed.universe.names, p.recorded, time.Now().UnixNano())
		p.recorded = p.recorded[:0]
	}

	p.sent += uint64(sent)
	if owed > 0 {
		p.behind += float64(owed)
		p.feed.stats.behind.Store(uint64(p.behind))
	}
	p.publish()

	return sent + owed, p.yielded
}

// tick reports false, and the walk stays where it is, when no subscriber can take the frame.
func (p *synthPump) tick(i int, symbol *synthSymbol, ts int64) bool {
	if !p.pick(i) {
		return false
	}

	k, text, _ := symbol.walk.Next()
	if k+1 == p.maxTicks {
		p.exhausted++
	}

	frame := build(&p.frame, symbol.head, ts, text)
	p.send(frame)
	if p.feed.cfg.Dup > 0 && p.dirty.Float64() < p.feed.cfg.Dup {
		p.send(frame)
		p.dups++
	}

	if p.history != nil {
		h := &p.history[i]
		h[k&historyMask].size = uint8(copy(h[k&historyMask].text[:], text))
		if p.dirty.Float64() < p.feed.cfg.Late {
			if j := 1 + p.dirty.Int64N(maxLateSteps); k >= j {
				old := &h[(k-j)&historyMask]
				p.send(build(&p.lateFrame, symbol.head, ts-j*p.stepSeconds, old.text[:old.size]))
				p.lates++
			}
		}
	}

	p.skipped += uint64(p.missed)
	if p.feed.recorder != nil {
		record := tickRecord{symbol: int32(i), ts: ts}
		record.size = uint8(copy(record.text[:], text))
		p.recorded = append(p.recorded, record)
	}

	return true
}

// build seals the price event into a frame in place, behind ws.Reserve spare bytes.
func build(buf *[]byte, head []byte, ts int64, price []byte) []byte {
	b := (*buf)[:ws.Reserve]
	b = append(b, head...)
	b = strconv.AppendInt(b, ts, 10)
	b = append(b, `,"price":`...)
	b = append(b, price...)
	b = append(b, '}')
	*buf = b

	return ws.Seal(b, ws.OpText)
}

func (p *synthPump) publish() {
	stats := &p.feed.stats
	stats.sent.Store(p.sent)
	stats.dup.Store(p.dups)
	stats.late.Store(p.lates)
	stats.exhausted.Store(p.exhausted)
	stats.skipped.Store(p.skipped)
}

func (p *synthPump) target(now time.Time) float64 {
	return p.feed.cfg.Rate * p.feed.cfg.Profile.At(now.Sub(p.feed.start))
}

func (p *synthPump) meanTarget(from, to time.Time) float64 {
	if !to.After(from) {
		return p.target(to)
	}
	profile := p.feed.cfg.Profile
	area := profile.Integral(to.Sub(p.feed.start)) - profile.Integral(from.Sub(p.feed.start))

	return p.feed.cfg.Rate * area / to.Sub(from).Seconds()
}

// sentBySymbol must be called after run returned.
func (p *synthPump) sentBySymbol() []int64 {
	out := make([]int64, len(p.symbols))
	for i := range p.symbols {
		out[i] = p.symbols[i].walk.Sent()
	}

	return out
}
