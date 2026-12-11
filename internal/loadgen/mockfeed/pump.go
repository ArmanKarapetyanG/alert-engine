package mockfeed

import (
	"fmt"
	"math/rand/v2"
	"strconv"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/series"
	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/ws"
)

// dirtyStream is the second PCG seed of the dup/late generator. Symbol walks
// use their index there, which never reaches 2^63, so the streams differ.
const dirtyStream = 1 << 63

// synthSymbol is one symbol of the synthetic universe.
type synthSymbol struct {
	walk *series.Series
	head []byte // the price event up to the timestamp value, built once
}

// priceText is a copy of a price for late frames.
type priceText struct {
	n uint8
	b [series.MaxText]byte
}

// synthPump paces canonical ticks: rate × profile per second, round-robin
// over the symbols that have a subscriber, in batches queued for the
// connections' writers.
type synthPump struct {
	batcher
	f         *Feed
	syms      []synthSymbol  // len = symbols
	hist      [][4]priceText // last four prices per symbol; nil without --late
	dirty     *rand.Rand     // dup and late decisions only
	step      int64          // --ts-step in seconds
	limit     int64          // ticks per symbol: series.MaxTicks; tests lower it
	credit    float64        // ticks owed
	behind    float64        // ticks owed but never sent: the pump or the clients could not keep up
	frame     []byte         // canonical frame being built
	lateFrame []byte         // late frame being built
	recs      []recTick      // this batch's canonical ticks for --record; len ≤ maxBatchTicks

	sent, dups, lates, exhausted uint64 // published to Feed.stats per batch
}

func newSynthPump(f *Feed) *synthPump {
	cfg, n := f.cfg, f.uni.size()
	p := &synthPump{
		batcher:   batcher{reg: f.reg},
		f:         f,
		syms:      make([]synthSymbol, n),
		dirty:     rand.New(rand.NewPCG(uint64(cfg.Seed), dirtyStream)),
		step:      int64(cfg.TSStep / time.Second),
		limit:     series.MaxTicks,
		frame:     make([]byte, ws.Reserve, 256),
		lateFrame: make([]byte, ws.Reserve, 256),
	}
	for i := range p.syms {
		p.syms[i] = synthSymbol{
			walk: series.New(cfg.Seed, i, cfg.Volatility),
			head: fmt.Appendf(nil, `{"event":"price","symbol":"%s","exchange":"SIM","type":"Synthetic","timestamp":`, f.uni.names[i]),
		}
	}
	if cfg.Late > 0 {
		p.hist = make([][4]priceText, n)
	}

	return p
}

// run paces the ticks. It wakes every millisecond, and also as soon as a
// writer takes a full queue, so a batch that yielded goes on at once and a
// single fast client is limited by its socket, not by queueLimit per wake.
func (p *synthPump) run(stop <-chan struct{}) {
	t := time.NewTicker(wake)
	defer t.Stop()
	last := time.Now()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
		case <-p.f.room:
		}
		now := time.Now()
		dt := now.Sub(last)
		last = now
		if p.f.stalled(now) || p.reg.nactive.Load() == 0 {
			p.credit = 0 // nothing is owed while nobody listens
			continue
		}
		p.accrue(dt, now)
		for p.credit >= 1 {
			n := min(int(p.credit), maxBatchTicks)
			used, yielded := p.batch(n, now)
			p.credit -= float64(used)
			if yielded {
				break // the rest waits for the writer that is taking its queue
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

// target is the rate × the profile's multiplier at now.
func (p *synthPump) target(now time.Time) float64 {
	return p.f.cfg.Rate * p.f.cfg.Profile.At(now.Sub(p.f.start))
}

// meanTarget is the target averaged over [from, to], so it compares with the
// rate actually sent over the same interval.
func (p *synthPump) meanTarget(from, to time.Time) float64 {
	if !to.After(from) {
		return p.target(to)
	}
	prof := p.f.cfg.Profile
	area := prof.Integral(to.Sub(p.f.start)) - prof.Integral(from.Sub(p.f.start))

	return p.f.cfg.Rate * area / to.Sub(from).Seconds()
}

// accrue adds the ticks owed for dt. Debt beyond catchUp worth of ticks
// (plus one, so slow rates still tick) is dropped and counted as behind.
func (p *synthPump) accrue(dt time.Duration, now time.Time) {
	rate := p.target(now)
	p.credit += rate * dt.Seconds()
	if limit := rate*catchUp.Seconds() + 1; p.credit > limit {
		p.behind += p.credit - limit
		p.credit = limit
		p.f.stats.behind.Store(uint64(p.behind))
	}
}

// batch uses up to n of the round robin's turns and returns how many it
// used, and whether it yielded to a writer (see pick). A turn is a tick sent,
// or a tick owed to a symbol whose subscribers' queues are all full, counted
// as behind: its share does not go to the other symbols, so one slow client
// changes no other symbol's rate. A walk that is over, or a symbol whose
// subscribers are all closing, takes no turn. A batch looks at no more than
// n + len(active) symbols, which bounds how long it holds the locks.
func (p *synthPump) batch(n int, now time.Time) (int, bool) {
	if p.f.stalled(now) {
		return 0, false
	}
	ts := now.Unix() / p.step * p.step
	p.reg.mu.Lock()
	p.yielded = false
	sent, owed, idle := 0, 0, 0
	for sent+owed < n && idle < len(p.reg.active) && !p.yielded {
		i := p.reg.next()
		s := &p.syms[i]
		switch {
		case s.walk.Sent() >= p.limit:
			idle++
		case p.tick(i, s, ts):
			sent++
		case p.yielded:
			p.reg.again() // the symbol keeps its turn
		case p.full > 0:
			owed++
		default:
			idle++
		}
	}
	p.release()
	p.reg.mu.Unlock()
	if p.f.rec != nil && len(p.recs) > 0 {
		p.f.rec.write(p.f.uni.names, p.recs, time.Now().UnixNano())
		p.recs = p.recs[:0]
	}
	p.sent += uint64(sent)
	if owed > 0 {
		p.behind += float64(owed)
		p.f.stats.behind.Store(uint64(p.behind))
	}
	p.publish()

	return sent + owed, p.yielded
}

// tick advances symbol i by one canonical tick and queues its frames for
// the subscribers that can take them: the tick, maybe an identical dup,
// maybe a late frame that repeats an earlier price with an earlier
// timestamp. It is false, and the walk stays where it is, when no subscriber
// can. It allocates nothing once the buffers have grown.
func (p *synthPump) tick(i int, s *synthSymbol, ts int64) bool {
	if !p.pick(i) {
		return false
	}
	k, text, _ := s.walk.Next()
	if k+1 == p.limit {
		p.exhausted++
	}
	frame := build(&p.frame, s.head, ts, text)
	p.send(frame)
	if p.f.cfg.Dup > 0 && p.dirty.Float64() < p.f.cfg.Dup {
		p.send(frame)
		p.dups++
	}
	if p.hist != nil {
		h := &p.hist[i]
		h[k&3].n = uint8(copy(h[k&3].b[:], text))
		if p.dirty.Float64() < p.f.cfg.Late {
			if j := 1 + p.dirty.Int64N(3); k >= j {
				old := &h[(k-j)&3]
				p.send(build(&p.lateFrame, s.head, ts-j*p.step, old.b[:old.n]))
				p.lates++
			}
		}
	}
	p.skipped += uint64(p.full)
	if p.f.rec != nil {
		r := recTick{sym: int32(i), ts: ts}
		r.n = uint8(copy(r.text[:], text))
		p.recs = append(p.recs, r)
	}

	return true
}

// build writes a price event behind ws.Reserve spare bytes and seals it into
// a frame in place.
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
	st := &p.f.stats
	st.sent.Store(p.sent)
	st.dup.Store(p.dups)
	st.late.Store(p.lates)
	st.exhausted.Store(p.exhausted)
	st.skipped.Store(p.skipped)
}

// sentBySymbol is the summary's sent array; call it after run returned.
func (p *synthPump) sentBySymbol() []int64 {
	out := make([]int64, len(p.syms))
	for i := range p.syms {
		out[i] = p.syms[i].walk.Sent()
	}

	return out
}
