package mockfeed

import (
	"slices"
	"testing"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/series"
	"github.com/gorilla/websocket"
)

// classifier sorts a connection's frames into canonical ticks, dups and late
// frames using only the series, as an independent checker would.
type classifier struct {
	t        *testing.T
	f        *Feed
	expected [][]series.Tick // per symbol, more than will be sent
	count    []int           // canonical ticks seen per symbol
	lastRaw  []string        // last canonical frame per symbol
	lastTS   []int64
	prevSym  int // symbol of the previous frame, -1 at the start
	kinds    []string
	dup      int
	late     int
}

func newClassifier(t *testing.T, f *Feed, ticks int64) *classifier {
	n := f.uni.size()
	c := &classifier{t: t, f: f, expected: make([][]series.Tick, n), count: make([]int, n),
		lastRaw: make([]string, n), lastTS: make([]int64, n), prevSym: -1}
	for i := range n {
		c.expected[i] = series.First(f.cfg.Seed, i, f.cfg.Volatility, ticks)
	}

	return c
}

func (c *classifier) add(ev event) {
	i, ok := c.f.uni.lookup(ev.Symbol)
	if !ok {
		c.t.Fatalf("unknown symbol in %s", ev.raw)
	}
	step := int64(c.f.cfg.TSStep / time.Second)
	k := c.count[i] - 1 // last canonical tick of the symbol
	follows := c.prevSym == i
	c.prevSym = i
	switch {
	case ev.Price.String() == c.expected[i][k+1].Text:
		c.count[i]++
		c.lastRaw[i], c.lastTS[i] = ev.raw, ev.Timestamp
		c.kinds = append(c.kinds, "tick")
		return
	case follows && ev.raw == c.lastRaw[i]:
		c.dup++
		c.kinds = append(c.kinds, "dup")
		return
	case follows && k >= 0:
		for j := 1; j <= 3 && k-j >= 0; j++ {
			if ev.Price.String() == c.expected[i][k-j].Text && ev.Timestamp == c.lastTS[i]-int64(j)*step {
				c.late++
				c.kinds = append(c.kinds, "late")
				return
			}
		}
	}
	c.t.Fatalf("frame is neither the next tick (%s), a dup nor a late frame: %s", c.expected[i][k+1].Text, ev.raw)
}

// runDirty reads a dirty feed until it has n frames, stops the feed, reads
// the rest up to the close frame and returns the classifier and summary.
func runDirty(t *testing.T, seed int64, n int, step time.Duration) (*classifier, Summary) {
	tf := startFeed(t, func(c *Config) {
		c.Seed, c.Symbols, c.Rate, c.Dup, c.Late, c.TSStep = seed, 4, 3000, 0.3, 0.3, step
	})
	conn := dial(t, tf.url)
	conn.subscribe(symbolList(tf.Feed, 0, 1, 2, 3))
	cl := newClassifier(t, tf.Feed, int64(n))
	for range n {
		cl.add(decode(t, conn.mustRead()))
	}
	summary := make(chan Summary, 1)
	go func() { summary <- tf.stop() }()
	for {
		msg, err := conn.read()
		if err != nil {
			if !websocket.IsCloseError(err, websocket.CloseGoingAway) {
				t.Fatalf("ended with %v, want close 1001", err)
			}
			break
		}
		cl.add(decode(t, msg))
	}

	return cl, <-summary
}

func TestDupAndLateFrames(t *testing.T) {
	for _, step := range []time.Duration{time.Second, time.Minute} {
		cl, sum := runDirty(t, 7, 3000, step)
		ticks := 0
		for i, n := range cl.count {
			ticks += n
			if sum.Sent[i] != int64(n) {
				t.Errorf("symbol %d: summary sent %d, client saw %d canonical ticks", i, sum.Sent[i], n)
			}
		}
		if uint64(cl.dup) != sum.Dup || uint64(cl.late) != sum.Late {
			t.Errorf("client saw dup %d late %d, summary says %d and %d", cl.dup, cl.late, sum.Dup, sum.Late)
		}
		// p = 0.3 each; late is skipped while k < j, a handful of ticks.
		if share := float64(cl.dup) / float64(ticks); share < 0.25 || share > 0.35 {
			t.Errorf("dup share %.3f of %d ticks, want about 0.3", share, ticks)
		}
		if share := float64(cl.late) / float64(ticks); share < 0.25 || share > 0.35 {
			t.Errorf("late share %.3f of %d ticks, want about 0.3", share, ticks)
		}
	}
}

// The dirty decisions come from their own generator seeded by --seed, and a
// subscription made in one message fixes the round-robin order, so the same
// seed gives the same sequence of frames.
func TestDirtyFeedIsReproducible(t *testing.T) {
	a, _ := runDirty(t, 11, 400, time.Second)
	b, _ := runDirty(t, 11, 400, time.Second)
	c, _ := runDirty(t, 12, 400, time.Second)
	if !slices.Equal(a.kinds[:400], b.kinds[:400]) {
		t.Fatalf("same seed, different sequences:\n%v\n%v", a.kinds[:40], b.kinds[:40])
	}
	if slices.Equal(a.kinds[:400], c.kinds[:400]) {
		t.Fatal("seeds 11 and 12 produced the same dup/late sequence")
	}
}
