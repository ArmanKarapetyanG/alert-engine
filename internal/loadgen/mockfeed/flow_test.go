package mockfeed

import (
	"fmt"
	"testing"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/series"
)

func TestOnlySubscribedSymbolsArrive(t *testing.T) {
	tf := startFeed(t, nil)
	c := dial(t, tf.url)
	c.subscribe(symbolList(tf.Feed, 1, 6))
	counts := map[string]int{}
	for _, ev := range c.prices(300) {
		counts[ev.Symbol]++
		want := fmt.Sprintf(`{"event":"price","symbol":%q,"exchange":"SIM","type":"Synthetic","timestamp":%d,"price":%s}`,
			ev.Symbol, ev.Timestamp, ev.Price)
		if ev.raw != want {
			t.Fatalf("frame %s\nwant  %s", ev.raw, want)
		}
	}
	a, b := counts["SIM/0002"], counts["SIM/0007"]
	if len(counts) != 2 || a+b != 300 || a-b > 1 || b-a > 1 {
		t.Fatalf("received %v; want SIM/0002 and SIM/0007 in turn", counts)
	}
}

func TestUnsubscribeAndResetStopTicks(t *testing.T) {
	tf := startFeed(t, nil)
	c := dial(t, tf.url)
	c.subscribe(symbolList(tf.Feed, 0, 1, 2))
	c.prices(30)

	c.send(`{"action":"unsubscribe","params":{"symbols":"SIM/0001"}}`)
	c.sync() // ticks built before the unsubscribe arrive before this answer
	time.Sleep(200 * time.Millisecond)
	after := c.sync()
	if len(after) == 0 {
		t.Fatal("no ticks for the symbols still subscribed")
	}
	for _, ev := range after {
		if ev.Symbol == "SIM/0001" {
			t.Fatalf("SIM/0001 still arrives after unsubscribe: %s", ev.raw)
		}
	}

	c.send(`{"action":"reset"}`)
	c.sync()
	time.Sleep(200 * time.Millisecond)
	if after = c.sync(); len(after) != 0 {
		t.Fatalf("%d ticks after reset, first %s", len(after), after[0].raw)
	}
	if conns, subscribed := tf.reg.usage(); conns != 1 || subscribed != 0 {
		t.Fatalf("usage after reset: %d connections, %d symbols", conns, subscribed)
	}
}

// What the verifier relies on: the k-th frame of symbol i carries exactly
// series tick k of (seed, i), whatever else was subscribed.
func TestCanonicalFramesRebuildFromSeries(t *testing.T) {
	for _, step := range []time.Duration{time.Second, time.Minute} {
		tf := startFeed(t, func(c *Config) { c.Seed, c.Volatility, c.TSStep = 42, 0.002, step })
		c := dial(t, tf.url)
		c.subscribe(symbolList(tf.Feed, 2, 7, 9))
		begin := time.Now().Unix()
		bySymbol := map[string][]event{}
		for _, ev := range c.prices(600) {
			bySymbol[ev.Symbol] = append(bySymbol[ev.Symbol], ev)
		}
		end := time.Now().Unix()
		stepS := int64(step / time.Second)
		for _, i := range []int{2, 7, 9} {
			got := bySymbol[tf.uni.names[i]]
			want := series.First(42, i, 0.002, int64(len(got)))
			for k, ev := range got {
				if ev.Price.String() != want[k].Text {
					t.Fatalf("step %v, symbol %d tick %d: price %s, want %s", step, i, k, ev.Price, want[k].Text)
				}
				if p, _ := ev.Price.Float64(); p != want[k].Price {
					t.Fatalf("tick %d parses to %v, want %v", k, p, want[k].Price)
				}
				if ev.Timestamp%stepS != 0 || ev.Timestamp < begin/stepS*stepS || ev.Timestamp > end {
					t.Fatalf("timestamp %d: want a multiple of %d in [%d, %d]", ev.Timestamp, stepS, begin, end)
				}
			}
			if len(got) != 200 {
				t.Fatalf("symbol %d: %d ticks of 600, want an even round robin", i, len(got))
			}
		}
	}
}

// A walk moves only when its tick goes out: a symbol nobody hears stands
// still, so the summary's sent counts are exactly what the verifier replays.
func TestUnheardSymbolsStandStill(t *testing.T) {
	tf := startFeed(t, func(c *Config) { c.Seed = 7 })
	c := dial(t, tf.url)
	a, b := tf.uni.names[0], tf.uni.names[1]
	c.subscribe(a)
	heard := len(c.prices(50))
	c.send(`{"action":"unsubscribe","params":{"symbols":"` + a + `"}}`)
	heard += len(c.sync()) // ticks built before the unsubscribe
	time.Sleep(200 * time.Millisecond)
	c.subscribe(a + "," + b)
	next := map[string]int{a: heard, b: 0}
	walks := map[string][]series.Tick{
		a: series.First(7, 0, tf.cfg.Volatility, int64(heard+100)),
		b: series.First(7, 1, tf.cfg.Volatility, 100),
	}
	for _, ev := range c.prices(100) {
		if k := next[ev.Symbol]; ev.Price.String() != walks[ev.Symbol][k].Text {
			t.Fatalf("%s: %s is not tick %d of its walk: it moved while unheard", ev.Symbol, ev.Price, k)
		}
		next[ev.Symbol]++
	}
	if next[b] < 49 {
		t.Fatalf("ticks after resubscribing %v", next)
	}
}

// Ticks are paid for in wall time: over a second the feed sends close to
// the rate, and a profile multiplies it.
func TestRateAndProfile(t *testing.T) {
	tf := startFeed(t, func(c *Config) {
		c.Rate = 1000
		c.Profile = mustProfile(t, "500ms@1x,500ms@4x")
	})
	c := dial(t, tf.url)
	c.subscribe(symbolList(tf.Feed, 0, 1, 2, 3))
	start := time.Now()
	var slow, fast int
	for time.Since(start) < 2*time.Second {
		ev := decode(t, c.mustRead())
		if ev.Event != "price" {
			continue
		}
		if phase := time.Since(tf.start) % time.Second; phase > 50*time.Millisecond && phase < 450*time.Millisecond {
			slow++
		} else if phase > 550*time.Millisecond && phase < 950*time.Millisecond {
			fast++
		}
	}
	// Two cycles, 0.8 s observed in each phase: 800 slow and 3200 fast ticks.
	if slow < 600 || slow > 1000 || fast < 2600 || fast > 3800 {
		t.Fatalf("slow-phase ticks %d (want ~800), fast-phase ticks %d (want ~3200)", slow, fast)
	}
	if b := tf.stats.behind.Load(); b != 0 {
		t.Fatalf("behind %d at a rate the pump easily sustains", b)
	}
}

func TestAccrueDropsOldDebt(t *testing.T) {
	f, err := New(func() Config { c := Defaults(); c.Rate = 1000; return c }())
	if err != nil {
		t.Fatal(err)
	}
	f.start = time.Now()
	p := f.pump.(*synthPump)
	p.accrue(10*time.Millisecond, f.start)
	if p.credit != 10 || p.behind != 0 {
		t.Fatalf("after 10 ms: credit %v behind %v, want 10 and 0", p.credit, p.behind)
	}
	p.accrue(200*time.Millisecond, f.start) // a 200 ms stall
	if p.credit != 51 || p.behind != 159 || f.stats.behind.Load() != 159 {
		t.Fatalf("after a stall: credit %v behind %v, want 51 (50 ms + 1) and 159", p.credit, p.behind)
	}
}
