package mockfeed

import (
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/series"
)

// Under --drop-conn, a client that reads everything receives every tick the
// summary counts, each the next step of its walk: a drop delivers what was
// queued, then cuts the socket. Before, the walks went on for a dropped
// connection until its read loop noticed, and the ticks a slow client had
// not taken yet were counted as sent and lost, so the next round started
// with a gap.
func TestDropConnLosesNoTicks(t *testing.T) {
	for _, tt := range []struct {
		name string
		rate float64
		slow bool // reads slower than the feed sends: its queue is full at each drop
	}{
		{"fast reader", 5000, false},
		{"slow reader", 100000, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tf := startFeed(t, func(c *Config) { c.Symbols, c.Rate, c.DropConn = 1, tt.rate, 300*time.Millisecond })
			walk := series.New(tf.cfg.Seed, 0, tf.cfg.Volatility)
			var got int64
			for round := range 3 {
				c := dial(t, tf.url)
				c.send(`{"action":"subscribe","params":{"symbols":"SIM/0001"}}`)
				for n := 0; ; n++ {
					msg, err := c.read()
					if err != nil {
						if !websocket.IsCloseError(err, websocket.CloseAbnormalClosure) {
							t.Fatalf("round %d ended with %v, want a drop (1006)", round, err)
						}
						break
					}
					if tt.slow && n%50 == 0 {
						time.Sleep(time.Millisecond)
					}
					ev := decode(t, msg)
					if ev.Event != "price" {
						continue
					}
					if _, want, _ := walk.Next(); ev.Price.String() != string(want) {
						t.Fatalf("round %d: tick %d is %s, want %s: ticks were taken from the walk and never arrived", round, got, ev.Price, want)
					}
					got++
				}
			}
			sum := tf.stop()
			if sum.Sent[0] != got || sum.Drops != 3 {
				t.Fatalf("summary: sent %d, drops %d; the client received %d in 3 drops", sum.Sent[0], sum.Drops, got)
			}
			t.Logf("%d ticks in 3 rounds, behind %d", got, sum.Behind)
		})
	}
}

// After a protocol error the feed closes with 1002 and takes no more ticks
// from the walks for that connection, although the client keeps its socket
// open: before, the walks went on for up to a second while the feed waited
// for the client to close.
func TestProtocolErrorStopsTheWalks(t *testing.T) {
	tf := startFeed(t, func(c *Config) { c.Symbols, c.Rate = 1, 2000 })
	c, raw := rawDial(t, tf.url)
	c.SetCloseHandler(func(int, string) error { return nil }) // never answers: the feed lingers its full second
	if err := c.WriteMessage(websocket.TextMessage, []byte(`{"action":"subscribe","params":{"symbols":"SIM/0001"}}`)); err != nil {
		t.Fatal(err)
	}
	walk := series.New(tf.cfg.Seed, 0, tf.cfg.Volatility)
	var got int64
	_, msg, err := c.ReadMessage()
	for ; err == nil; _, msg, err = c.ReadMessage() {
		ev := decode(t, msg)
		if ev.Event != "price" {
			continue
		}
		if _, want, _ := walk.Next(); ev.Price.String() != string(want) {
			t.Fatalf("tick %d is %s, want %s", got, ev.Price, want)
		}
		if got++; got == 50 {
			if _, err := raw.Write(frame(0x81, []byte(`{"action":"heartbeat"}`), false)); err != nil { // unmasked
				t.Fatal(err)
			}
		}
	}
	if !websocket.IsCloseError(err, websocket.CloseProtocolError) {
		t.Fatalf("ended with %v, want close 1002", err)
	}
	time.Sleep(1200 * time.Millisecond) // the socket stays open, unread
	if sum := tf.stop(); sum.Sent[0] != got {
		t.Fatalf("summary sent %d; the client received %d before the close frame", sum.Sent[0], got)
	}
}
