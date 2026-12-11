package mockfeed

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/ws"
)

const (
	// maxReplayFrames bounds a recording held in memory (30 minutes of the
	// live Basic stream is 3 433 frames).
	maxReplayFrames = 10_000_000
	// maxReplayLine bounds one line of the recording.
	maxReplayLine = 1 << 20
)

// recording is a feed recording ({"t_ms", "raw"} per line, as
// scripts/record-feed.sh writes it) reduced to its price frames.
type recording struct {
	names   []string                   // every symbol of the file, sorted: the universe; len ≤ MaxSymbols
	entries map[string]json.RawMessage // subscribe-status success entries by symbol; len ≤ MaxSymbols
	frames  []replayFrame              // len ≤ maxReplayFrames
	data    []byte                     // every frame, WebSocket header included
	cycle   time.Duration              // one pass, including a mean gap before the loop
}

type replayFrame struct {
	at       time.Duration // since the first price frame
	sym      int32
	off, end int
}

func loadRecording(path string) (*recording, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	type priceLine struct {
		tMs    int64
		symbol string
		raw    string
	}
	var prices []priceLine
	rec := &recording{entries: map[string]json.RawMessage{}}
	sc := bufio.NewScanner(file)
	sc.Buffer(make([]byte, 64<<10), maxReplayLine)
	for n := 1; sc.Scan(); n++ {
		if len(bytes.TrimSpace(sc.Bytes())) == 0 {
			continue
		}
		var line struct {
			TMs int64  `json:"t_ms"`
			Raw string `json:"raw"`
		}
		if err := json.Unmarshal(sc.Bytes(), &line); err != nil {
			return nil, fmt.Errorf("%s:%d: %w", path, n, err)
		}
		var ev struct {
			Event   string            `json:"event"`
			Symbol  string            `json:"symbol"`
			Success []json.RawMessage `json:"success"`
		}
		if json.Unmarshal([]byte(line.Raw), &ev) != nil {
			continue // not a JSON object: nothing to replay
		}
		switch {
		case ev.Event == "price" && ev.Symbol != "":
			if len(line.Raw) >= 1<<16 || len(prices) == maxReplayFrames {
				return nil, fmt.Errorf("%s:%d: frame over 64 KiB or more than %d frames", path, n, maxReplayFrames)
			}
			prices = append(prices, priceLine{line.TMs, ev.Symbol, line.Raw})
		case ev.Event == "subscribe-status":
			for _, e := range ev.Success {
				var s struct {
					Symbol string `json:"symbol"`
				}
				if json.Unmarshal(e, &s) != nil || s.Symbol == "" {
					continue
				}
				if _, seen := rec.entries[s.Symbol]; !seen && len(rec.entries) == MaxSymbols {
					return nil, fmt.Errorf("%s:%d: more than %d subscribed symbols", path, n, MaxSymbols)
				}
				rec.entries[s.Symbol] = e
			}
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if len(prices) == 0 {
		return nil, fmt.Errorf("%s: no price frames", path)
	}

	// The universe is every symbol of the file: those with prices and those
	// the recorded subscription accepted but that never ticked (AAPL outside
	// US hours), which a client can subscribe to and hear nothing from.
	index := map[string]int32{}
	for _, p := range prices {
		index[p.symbol] = 0
	}
	for name := range rec.entries {
		index[name] = 0
	}
	if len(index) > MaxSymbols {
		return nil, fmt.Errorf("%s: %d symbols, more than %d", path, len(index), MaxSymbols)
	}
	for name := range index {
		rec.names = append(rec.names, name)
	}
	slices.Sort(rec.names)
	for i, name := range rec.names {
		index[name] = int32(i)
	}
	first, at := prices[0].tMs, time.Duration(0)
	for _, p := range prices {
		// Arrival times never go back, so the schedule is monotonic.
		at = max(at, time.Duration(p.tMs-first)*time.Millisecond)
		off := len(rec.data)
		rec.data = ws.AppendFrame(rec.data, ws.OpText, []byte(p.raw))
		rec.frames = append(rec.frames, replayFrame{at: at, sym: index[p.symbol], off: off, end: len(rec.data)})
	}
	rec.cycle = time.Second
	if n := len(rec.frames); n > 1 {
		rec.cycle = max(at+at/time.Duration(n-1), time.Millisecond)
	}

	return rec, nil
}

// replayPump sends the recording's price frames to the subscribers of their
// symbols, keeping the recorded gaps divided by --speed, in a loop. A stall
// pauses the replay clock, as a stall stops the synthetic walks.
type replayPump struct {
	batcher
	f      *Feed
	rec    *recording
	dirty  *rand.Rand
	speed  float64
	sent   []int64 // frames sent per symbol; len = symbols
	total  uint64
	dups   uint64
	behind uint64
}

func newReplayPump(f *Feed, rec *recording) *replayPump {
	return &replayPump{
		batcher: batcher{reg: f.reg},
		f:       f,
		rec:     rec,
		dirty:   rand.New(rand.NewPCG(uint64(f.cfg.Seed), dirtyStream)),
		speed:   f.cfg.Speed,
		sent:    make([]int64, len(rec.names)),
	}
}

func (p *replayPump) target(time.Time) float64 {
	return float64(len(p.rec.frames)) / p.rec.cycle.Seconds() * p.speed
}

// meanTarget is the nominal rate: a replay keeps no schedule of its own.
func (p *replayPump) meanTarget(_, to time.Time) float64 { return p.target(to) }

func (p *replayPump) sentBySymbol() []int64 { return slices.Clone(p.sent) }

func (p *replayPump) run(stop <-chan struct{}) {
	t := time.NewTicker(wake)
	defer t.Stop()
	start := time.Now()
	last, paused := start, time.Duration(0)
	var next, loop int
	for {
		select {
		case <-stop:
			return
		case <-t.C:
		case <-p.f.room: // a batch that yielded goes on
		}
		now := time.Now()
		if p.f.stalled(now) {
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

// batch handles up to maxBatchTicks frames due by replay position pos and
// returns how many it handled. Frames more than catchUp late (in wall time),
// and frames whose subscribers' queues are all full, are dropped and counted
// as behind: the replay is one ordered stream, so one slow client must not
// hold up the symbols of the others. A batch that yields (see pick) leaves
// the frame for the next one.
func (p *replayPump) batch(pos time.Duration, next, loop *int) int {
	lateBy := time.Duration(float64(catchUp) * p.speed)
	handled := 0
	p.reg.mu.Lock()
	p.yielded = false
	for handled < maxBatchTicks && !p.yielded {
		fr := &p.rec.frames[*next]
		due := time.Duration(*loop)*p.rec.cycle + fr.at
		if due > pos {
			break
		}
		switch sym := int(fr.sym); {
		case !p.reg.subscribed(sym):
		case pos-due > lateBy:
			p.behind++
		case p.pick(sym):
			frame := p.rec.data[fr.off:fr.end]
			p.send(frame)
			p.sent[sym]++
			p.total++
			if p.f.cfg.Dup > 0 && p.dirty.Float64() < p.f.cfg.Dup {
				p.send(frame)
				p.dups++
			}
			p.skipped += uint64(p.full)
		case p.yielded:
			continue
		case p.full > 0:
			p.behind++
		}
		handled++
		if *next++; *next == len(p.rec.frames) {
			*next, *loop = 0, *loop+1
		}
	}
	p.release()
	p.reg.mu.Unlock()
	st := &p.f.stats
	st.sent.Store(p.total)
	st.dup.Store(p.dups)
	st.behind.Store(p.behind)
	st.skipped.Store(p.skipped)

	return handled
}
