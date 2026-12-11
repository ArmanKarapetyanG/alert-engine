package mockfeed

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// The shapes are copied from the live feed's recording: "fails" is null,
// not [], when nothing failed.
func TestSubscribeStatusShape(t *testing.T) {
	tf := startFeed(t, func(c *Config) { c.Rate = 50 })
	c := dial(t, tf.url)
	sim := func(n string) string { return `{"symbol":"SIM/` + n + `","exchange":"SIM","type":"SYNTHETIC"}` }
	tests := []struct {
		name, send, want string
	}{
		{"all known",
			`{"action":"subscribe","params":{"symbols":"SIM/0001,SIM/0002"}}`,
			`{"event":"subscribe-status","status":"ok","success":[` + sim("0001") + `,` + sim("0002") + `],"fails":null}`},
		{"one unknown",
			`{"action":"subscribe","params":{"symbols":"SIM/0003,ETH/USD"}}`,
			`{"event":"subscribe-status","status":"warning","success":[` + sim("0003") + `],"fails":[{"symbol":"ETH/USD"}]}`},
		{"all unknown",
			`{"action":"subscribe","params":{"symbols":"ETH/USD,SIM/0011,SIM/001"}}`,
			`{"event":"subscribe-status","status":"warning","success":null,"fails":[{"symbol":"ETH/USD"},{"symbol":"SIM/0011"},{"symbol":"SIM/001"}]}`},
		{"extended form",
			`{"action":"subscribe","params":{"symbols":[{"symbol":"SIM/0004","exchange":"SIM"},{"symbol":"AAPL","exchange":"NASDAQ"}]}}`,
			`{"event":"subscribe-status","status":"warning","success":[` + sim("0004") + `],"fails":[{"symbol":"AAPL"}]}`},
		{"again, with spaces",
			`{"action":"subscribe","params":{"symbols":" SIM/0001 , SIM/0005"}}`,
			`{"event":"subscribe-status","status":"ok","success":[` + sim("0001") + `,` + sim("0005") + `],"fails":null}`},
	}
	for _, tt := range tests {
		c.send(tt.send)
		if got := c.nextNonPrice(); got.raw != tt.want {
			t.Errorf("%s:\n got %s\nwant %s", tt.name, got.raw, tt.want)
		}
	}
	if _, subscribed := tf.reg.usage(); subscribed != 5 {
		t.Errorf("%d symbols subscribed, want 5 (subscribing twice is idempotent)", subscribed)
	}
}

func TestHeartbeatAndPing(t *testing.T) {
	tf := startFeed(t, nil)
	c := dial(t, tf.url)
	pongs := make(chan string, 1)
	c.c.SetPongHandler(func(data string) error { pongs <- data; return nil })
	if err := c.c.WriteControl(websocket.PingMessage, []byte("ping-42"), time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	c.send(`{"action":"heartbeat"}`)
	if got := c.mustRead(); string(got) != `{"event":"heartbeat","status":"ok"}` {
		t.Fatalf("heartbeat answer %s", got)
	}
	select { // the pong arrived before the heartbeat answer
	case got := <-pongs:
		if got != "ping-42" {
			t.Fatalf("pong payload %q", got)
		}
	default:
		t.Fatal("no pong before the heartbeat answer")
	}
}

func TestUnreadableMessagesAreCounted(t *testing.T) {
	tf := startFeed(t, nil)
	c := dial(t, tf.url)
	for _, msg := range []string{
		`not json`,
		`{"action":"dance"}`,
		`{"action":"subscribe"}`,
		`{"action":"subscribe","params":{"symbols":42}}`,
		`{"action":"subscribe","params":{"symbols":" , "}}`,
		`{"action":"unsubscribe","params":{"symbols":[]}}`,
		`["subscribe"]`,
	} {
		c.send(msg)
	}
	if err := c.c.WriteMessage(websocket.BinaryMessage, []byte{0xff, 0x00}); err != nil {
		t.Fatal(err)
	}
	c.sync()
	if got := tf.stats.ignored.Load(); got != 8 {
		t.Fatalf("ignored %d messages, want 8", got)
	}
	if ev := c.subscribe("SIM/0001"); ev.Status != "ok" {
		t.Fatalf("the connection no longer works: %s", ev.raw)
	}
}

// A subscribe naming 10 000 symbols is about 100 KB: the live feed takes
// messages up to 1 MB, this feed 64 KiB unless --max-message says more. The
// feed says so at start when its universe does not fit.
func TestMaxMessage(t *testing.T) {
	for _, tt := range []struct {
		max  int
		note bool
	}{{0, true}, {1 << 20, false}} { // 0: the default
		var log syncBuffer
		tf := startFeed(t, func(c *Config) {
			c.Symbols, c.Rate, c.Log = 10000, 1, &log
			if tt.max != 0 {
				c.MaxMessage = tt.max
			}
		})
		if note := strings.Contains(log.String(), "above the 65536-byte message limit"); note != tt.note {
			t.Errorf("max %d: note %v, want %v:\n%s", tt.max, note, tt.note, log.String())
		}
		c := dial(t, tf.url)
		c.send(`{"action":"subscribe","params":{"symbols":"` + allSymbols(tf.Feed) + `"}}`)
		if tt.max == 0 {
			if code := c.closeCode(); code != websocket.CloseMessageTooBig {
				t.Errorf("default limit: close %d, want 1009", code)
			}
			continue
		}
		if ev := c.nextNonPrice(); ev.Event != "subscribe-status" || ev.Status != "ok" {
			t.Errorf("max %d: got %.200s, want subscribe-status ok", tt.max, ev.raw)
		}
		if _, subscribed := tf.reg.usage(); subscribed != 10000 {
			t.Errorf("max %d: %d symbols subscribed, want 10000", tt.max, subscribed)
		}
	}
}

func TestParseSymbols(t *testing.T) {
	tests := []struct {
		raw  string
		want []string
	}{
		{`"AAPL,EUR/USD"`, []string{"AAPL", "EUR/USD"}},
		{`" AAPL , ,EUR/USD,"`, []string{"AAPL", "EUR/USD"}},
		{`[{"symbol":"AAPL","exchange":"NASDAQ"},{"symbol":"RY","mic_code":"XTSE"}]`, []string{"AAPL", "RY"}},
		{`[{"symbol":""}]`, nil},
		{`""`, nil},
		{`42`, nil},
		{`["AAPL"]`, nil},
		{``, nil},
		{`null`, nil},
	}
	for _, tt := range tests {
		got, ok := parseSymbols(json.RawMessage(tt.raw))
		if ok != (tt.want != nil) || !slices.Equal(got, tt.want) {
			t.Errorf("parseSymbols(%s) = %q, %v; want %q", tt.raw, got, ok, tt.want)
		}
	}
}
