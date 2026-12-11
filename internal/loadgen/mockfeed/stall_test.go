package mockfeed

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/series"
	"github.com/gorilla/websocket"
)

func TestStalledWindows(t *testing.T) {
	f := &Feed{cfg: Config{Stall: 300 * time.Millisecond, StallEvery: time.Second}, start: time.Unix(1000, 0)}
	ms := time.Millisecond
	tests := []struct {
		at      time.Duration
		stalled bool
		stalls  uint64
	}{
		{0, false, 0}, {300 * ms, false, 0}, {999 * ms, false, 0},
		{1000 * ms, true, 1}, {1299 * ms, true, 1}, {1300 * ms, false, 1},
		{2000 * ms, true, 2}, {2500 * ms, false, 2},
	}
	for _, tt := range tests {
		now := f.start.Add(tt.at)
		if f.stalled(now) != tt.stalled || f.stalls(now) != tt.stalls {
			t.Errorf("at %v: stalled %v stalls %d, want %v %d", tt.at, f.stalled(now), f.stalls(now), tt.stalled, tt.stalls)
		}
	}
	if (&Feed{start: f.start}).stalled(f.start.Add(time.Hour)) {
		t.Error("stalled without --stall")
	}
}

type arrival struct {
	at  time.Duration // since the feed started
	msg []byte
}

// During a stall the connection stays open but nothing at all comes out: no
// ticks, no subscribe-status, no heartbeat answers, no pongs. Commands still
// take effect, and their answers are held, not lost: they arrive in order
// when the stall ends, as on a stalled network, so a client still learns
// which symbols failed before the first tick of those that did not. The
// walks stand still, so the ticks resume where they stopped.
func TestStallSilencesEverything(t *testing.T) {
	ms := time.Millisecond
	tf := startFeed(t, func(c *Config) { c.Seed, c.Rate, c.Stall, c.StallEvery = 3, 2000, 300*ms, 600*ms })
	c := dial(t, tf.url)
	c.subscribe(symbolList(tf.Feed, 0, 1))
	arrivals := make(chan arrival, 1<<16) // 2000/s for 1.5 s fits
	// The pong handler runs in the reading goroutine, so pongs keep their
	// place among the messages.
	c.c.SetPongHandler(func(data string) error {
		arrivals <- arrival{time.Since(tf.start), []byte(`{"event":"pong","status":"` + data + `"}`)}
		return nil
	})
	go func() {
		defer close(arrivals)
		for {
			msg, err := c.read()
			if err != nil {
				return
			}
			arrivals <- arrival{time.Since(tf.start), msg}
		}
	}()

	time.Sleep(time.Until(tf.start.Add(700 * ms))) // inside the first stall, 600-900 ms
	c.send(`{"action":"subscribe","params":{"symbols":"SIM/0003,NOPE"}}`)
	c.send(`{"action":"heartbeat"}`)
	if err := c.c.WriteControl(websocket.PingMessage, []byte("stalled?"), time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Until(tf.start.Add(1100 * ms)))
	if !tf.stalled(time.Now().Add(200*ms)) || tf.stalls(time.Now()) != 1 {
		t.Fatal("the second stall does not start at 1200 ms")
	}
	c.send(`{"action":"heartbeat"}`) // sent between stalls: answered at once
	time.Sleep(time.Until(tf.start.Add(1150 * ms)))
	c.c.Close()

	var lastBefore, firstAfter time.Duration
	var replies []string // everything but prices, in arrival order: the 4 below
	count := map[string]int{}
	for a := range arrivals {
		ev := decode(t, a.msg)
		if a.at > 630*ms && a.at < 870*ms {
			t.Fatalf("%s arrived at %v, inside the stall", ev.raw, a.at)
		}
		if ev.Event != "price" {
			if a.at < 870*ms {
				t.Fatalf("%s arrived at %v, before the stall it was asked in ended", ev.raw, a.at)
			}
			replies = append(replies, ev.raw)
			continue
		}
		if a.at < 600*ms {
			lastBefore = a.at
		} else if firstAfter == 0 {
			firstAfter = a.at
		}
		if ev.Symbol == "SIM/0003" && len(replies) == 0 {
			t.Fatalf("%s arrived before the subscribe-status that confirms it", ev.raw)
		}
		i, _ := tf.uni.lookup(ev.Symbol)
		want := series.First(3, i, tf.cfg.Volatility, int64(count[ev.Symbol]+1))
		if ev.Price.String() != want[count[ev.Symbol]].Text {
			t.Fatalf("%s: tick %d is not the next of the walk", ev.raw, count[ev.Symbol])
		}
		count[ev.Symbol]++
	}
	if lastBefore < 550*ms || firstAfter < 880*ms || firstAfter > 1000*ms {
		t.Fatalf("ticks stop at %v and resume at %v; want about 600 ms and 900 ms", lastBefore, firstAfter)
	}
	want := []string{
		`{"event":"subscribe-status","status":"warning","success":[{"symbol":"SIM/0003","exchange":"SIM","type":"SYNTHETIC"}],"fails":[{"symbol":"NOPE"}]}`,
		`{"event":"heartbeat","status":"ok"}`,
		`{"event":"pong","status":"stalled?"}`,
		`{"event":"heartbeat","status":"ok"}`,
	}
	if !slices.Equal(replies, want) {
		t.Fatalf("replies after the stall:\n%s\nwant, in this order:\n%s", strings.Join(replies, "\n"), strings.Join(want, "\n"))
	}
	if count["SIM/0003"] == 0 {
		t.Fatal("the symbol subscribed during the stall never ticked")
	}
}

// The end of a run ends a stall: the close frame goes out at once, not when
// the stall would have ended.
func TestStopEndsAStall(t *testing.T) {
	ms := time.Millisecond
	tf := startFeed(t, func(c *Config) { c.Rate, c.Stall, c.StallEvery = 2000, 900*ms, time.Second })
	c := dial(t, tf.url)
	c.subscribe("SIM/0001")
	time.Sleep(time.Until(tf.start.Add(1100 * ms))) // inside the first stall, 1000-1900 ms
	begin := time.Now()
	go tf.stop()
	if code := c.closeCode(); code != websocket.CloseGoingAway || time.Since(begin) > 500*ms {
		t.Fatalf("close %d after %v; want 1001 at once", code, time.Since(begin))
	}
}
