package mockfeed

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/profile"
)

// testFeed is a feed served on 127.0.0.1 with an ephemeral port.
type testFeed struct {
	*Feed
	url  string // ws://.../v1/quotes/price
	http string // http://...
	stop func() Summary
}

// startFeed serves a small, fast feed; change adjusts the config first and
// prepare, if given, the feed before it serves.
func startFeed(t *testing.T, change func(*Config), prepare ...func(*Feed)) *testFeed {
	t.Helper()
	cfg := Defaults()
	cfg.Symbols, cfg.Rate, cfg.StatusEvery = 10, 2000, 0
	if change != nil {
		change(&cfg)
	}
	f, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range prepare {
		p(f)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan Summary, 1)
	go func() {
		sum, err := f.Serve(ctx, ln)
		if err != nil {
			t.Errorf("Serve: %v", err)
		}
		done <- sum
	}()
	tf := &testFeed{
		Feed: f,
		url:  "ws://" + ln.Addr().String() + "/v1/quotes/price",
		http: "http://" + ln.Addr().String(),
		stop: sync.OnceValue(func() Summary {
			cancel()
			return <-done
		}),
	}
	t.Cleanup(func() { tf.stop() })

	return tf
}

// client is the independent end: gorilla/websocket, never through a proxy.
type client struct {
	t *testing.T
	c *websocket.Conn
}

func dialer() *websocket.Dialer {
	return &websocket.Dialer{HandshakeTimeout: 5 * time.Second} // Proxy nil: HTTPS_PROXY is ignored
}

func dial(t *testing.T, url string) *client {
	t.Helper()
	c, _, err := dialer().Dial(url, nil)
	if err != nil {
		t.Fatalf("dial %s: %v", url, err)
	}
	t.Cleanup(func() { c.Close() })
	// A safety net against a hung test, not a timing assertion: gorilla
	// connections are unusable after a read deadline passes.
	_ = c.SetReadDeadline(time.Now().Add(20 * time.Second))

	return &client{t: t, c: c}
}

func (c *client) send(msg string) {
	c.t.Helper()
	if err := c.c.WriteMessage(websocket.TextMessage, []byte(msg)); err != nil {
		c.t.Fatalf("send %s: %v", msg, err)
	}
}

// read returns the next message as gorilla reads it: NextReader, then the
// whole message.
func (c *client) read() ([]byte, error) {
	_, r, err := c.c.NextReader()
	if err != nil {
		return nil, err
	}

	return io.ReadAll(r)
}

func (c *client) mustRead() []byte {
	c.t.Helper()
	msg, err := c.read()
	if err != nil {
		c.t.Fatalf("read: %v", err)
	}

	return msg
}

// event is any message of the feed, decoded loosely. Price keeps the exact
// text the feed wrote.
type event struct {
	Event     string      `json:"event"`
	Status    string      `json:"status"`
	Symbol    string      `json:"symbol"`
	Exchange  string      `json:"exchange"`
	Type      string      `json:"type"`
	Timestamp int64       `json:"timestamp"`
	Price     json.Number `json:"price"`
	raw       string
}

func decode(t *testing.T, msg []byte) event {
	t.Helper()
	var ev event
	if err := json.Unmarshal(msg, &ev); err != nil {
		t.Fatalf("decode %s: %v", msg, err)
	}
	ev.raw = string(msg)

	return ev
}

// nextNonPrice skips price events and returns the next other message.
func (c *client) nextNonPrice() event {
	c.t.Helper()
	for {
		ev := decode(c.t, c.mustRead())
		if ev.Event != "price" {
			return ev
		}
	}
}

// subscribe sends a subscribe command and returns its subscribe-status.
func (c *client) subscribe(symbols string) event {
	c.t.Helper()
	c.send(`{"action":"subscribe","params":{"symbols":"` + symbols + `"}}`)
	ev := c.nextNonPrice()
	if ev.Event != "subscribe-status" {
		c.t.Fatalf("got %s, want subscribe-status", ev.raw)
	}

	return ev
}

// sync sends a heartbeat and returns the price events that arrived before
// its answer.
func (c *client) sync() []event {
	c.t.Helper()
	c.send(`{"action":"heartbeat"}`)
	var prices []event
	for {
		ev := decode(c.t, c.mustRead())
		switch ev.Event {
		case "price":
			prices = append(prices, ev)
		case "heartbeat":
			return prices
		default:
			c.t.Fatalf("unexpected %s", ev.raw)
		}
	}
}

// prices reads n price events, failing on anything else.
func (c *client) prices(n int) []event {
	c.t.Helper()
	out := make([]event, 0, n)
	for len(out) < n {
		ev := decode(c.t, c.mustRead())
		if ev.Event != "price" {
			c.t.Fatalf("unexpected %s", ev.raw)
		}
		out = append(out, ev)
	}

	return out
}

// closeCode reads until the connection ends and returns its close code;
// 1006 means no close frame arrived.
func (c *client) closeCode() int {
	c.t.Helper()
	for {
		_, err := c.read()
		if err == nil {
			continue
		}
		var ce *websocket.CloseError
		if errors.As(err, &ce) {
			return ce.Code
		}
		c.t.Fatalf("connection ended with %v, not a close", err)
	}
}

// waitFor polls cond until it holds, failing the test after d.
func waitFor(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("after %v: %s", d, what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// plainHTTP is an HTTP client that never uses the environment's proxy.
var plainHTTP = &http.Client{Transport: &http.Transport{Proxy: nil}, Timeout: 5 * time.Second}

func mustProfile(t *testing.T, text string) profile.Profile {
	t.Helper()
	p, err := profile.Parse(text)
	if err != nil {
		t.Fatal(err)
	}

	return p
}

// symbolList is the comma-separated names of the given symbol indices.
func symbolList(f *Feed, indices ...int) string {
	parts := make([]string, len(indices))
	for n, i := range indices {
		parts[n] = f.uni.names[i]
	}

	return strings.Join(parts, ",")
}
