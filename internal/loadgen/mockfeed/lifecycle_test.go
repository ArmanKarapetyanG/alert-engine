package mockfeed

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/ws"
)

func TestDropConnClosesWithoutCloseFrame(t *testing.T) {
	tf := startFeed(t, func(c *Config) { c.DropConn, c.Rate = 150*time.Millisecond, 500 })
	for round := range 2 {
		c := dial(t, tf.url)
		c.subscribe("SIM/0001")
		if code := c.closeCode(); code != websocket.CloseAbnormalClosure {
			t.Fatalf("round %d: close code %d, want 1006 (no close frame)", round, code)
		}
	}
	deadline := time.Now().Add(2 * time.Second)
	for conns, _ := tf.reg.usage(); conns != 0; conns, _ = tf.reg.usage() {
		if time.Now().After(deadline) {
			t.Fatalf("%d connections still registered after the drops", conns)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if sum := tf.stop(); sum.Drops != 2 || sum.Connections != 2 {
		t.Fatalf("summary drops %d connections %d, want 2 and 2", sum.Drops, sum.Connections)
	}
}

func TestMaxConnsAnswers503(t *testing.T) {
	tf := startFeed(t, func(c *Config) { c.MaxConns = 2 })
	first := dial(t, tf.url)
	dial(t, tf.url)
	_, resp, err := dialer().Dial(tf.url, nil)
	if !errors.Is(err, websocket.ErrBadHandshake) || resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("third connection: %v, response %v; want 503", err, resp)
	}
	first.c.Close()
	deadline := time.Now().Add(2 * time.Second)
	for conns, _ := tf.reg.usage(); conns != 1; conns, _ = tf.reg.usage() {
		if time.Now().After(deadline) {
			t.Fatal("closed connection still holds its slot")
		}
		time.Sleep(10 * time.Millisecond)
	}
	dial(t, tf.url) // the freed slot is reused
}

func TestNonUpgradeRequests(t *testing.T) {
	tf := startFeed(t, nil)
	tests := []struct {
		method, path string
		headers      map[string]string
		want         int
	}{
		{"GET", "/", nil, 400},
		{"GET", "/v1/quotes/price", nil, 400},
		{"GET", "/", map[string]string{"Upgrade": "websocket", "Connection": "Upgrade", "Sec-WebSocket-Version": "8", "Sec-WebSocket-Key": "dGhlIHNhbXBsZSBub25jZQ=="}, 426},
		{"POST", "/", map[string]string{"Upgrade": "websocket", "Connection": "Upgrade", "Sec-WebSocket-Version": "13", "Sec-WebSocket-Key": "dGhlIHNhbXBsZSBub25jZQ=="}, 405},
		{"POST", "/status", nil, 405},
	}
	for _, tt := range tests {
		req, _ := http.NewRequest(tt.method, tf.http+tt.path, nil)
		for k, v := range tt.headers {
			req.Header.Set(k, v)
		}
		resp, err := plainHTTP.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != tt.want {
			t.Errorf("%s %s %v: %d, want %d", tt.method, tt.path, tt.headers, resp.StatusCode, tt.want)
		}
	}
}

// rawDial connects with gorilla but keeps the socket, so a test can write
// frames gorilla would never send and still let gorilla read the answer.
func rawDial(t *testing.T, url string) (*websocket.Conn, net.Conn) {
	t.Helper()
	var raw net.Conn
	d := dialer()
	d.NetDialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := (&net.Dialer{}).DialContext(ctx, network, addr)
		raw = c
		return c, err
	}
	c, _, err := d.Dial(url, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))

	return c, raw
}

// frame is a client frame with the given first byte and mask flag.
func frame(b0 byte, payload []byte, masked bool) []byte {
	out := []byte{b0}
	var m byte
	if masked {
		m = 0x80
	}
	switch n := len(payload); {
	case n < 126:
		out = append(out, m|byte(n))
	case n < 1<<16:
		out = append(out, m|126, byte(n>>8), byte(n))
	default:
		out = binary.BigEndian.AppendUint64(append(out, m|127), uint64(n))
	}
	if masked {
		out = append(out, 0, 0, 0, 0) // the zero key leaves the payload as is
	}

	return append(out, payload...)
}

// closeFrame is a client close frame with the given code and reason.
func closeFrame(code uint16, reason string) []byte {
	return frame(0x88, append(binary.BigEndian.AppendUint16(nil, code), reason...), true)
}

// Each client frame the feed must refuse gets its own close code; a valid
// close code is echoed. Codes a client may not send (1005, 1006 and 1015
// stand for "no code", "no close frame", "TLS failure"; others are
// unassigned) are a protocol error: echoed, they broke strict clients.
func TestMalformedClientFramesGetCloseCodes(t *testing.T) {
	tf := startFeed(t, nil)
	tests := []struct {
		name  string
		bytes []byte
		code  int
	}{
		{"unmasked frame", frame(0x81, []byte(`{"action":"heartbeat"}`), false), websocket.CloseProtocolError},
		{"ping over 125 bytes", frame(0x89, bytes.Repeat([]byte("p"), 126), true), websocket.CloseProtocolError},
		{"fragmented ping", frame(0x09, []byte("p"), true), websocket.CloseProtocolError},
		{"message over 64 KiB", frame(0x81, make([]byte, ws.MaxMessage+1), true), websocket.CloseMessageTooBig},
		{"fragments over 64 KiB", append(frame(0x01, make([]byte, ws.MaxMessage), true), frame(0x80, []byte("x"), true)...), websocket.CloseMessageTooBig},
		{"text not UTF-8", frame(0x81, []byte("{\"action\":\"heart\xffbeat\"}"), true), websocket.CloseInvalidFramePayloadData},
		{"close reason not UTF-8", closeFrame(1000, "bye\xff"), websocket.CloseInvalidFramePayloadData},
		{"close 1005", closeFrame(1005, ""), websocket.CloseProtocolError},
		{"close 1006", closeFrame(1006, ""), websocket.CloseProtocolError},
		{"close 1015", closeFrame(1015, ""), websocket.CloseProtocolError},
		{"close 999", closeFrame(999, ""), websocket.CloseProtocolError},
		{"close 0", closeFrame(0, ""), websocket.CloseProtocolError},
		{"close 1004", closeFrame(1004, ""), websocket.CloseProtocolError},
		{"close 2999", closeFrame(2999, ""), websocket.CloseProtocolError},
		{"close 5000", closeFrame(5000, ""), websocket.CloseProtocolError},
		{"close 1001 echoed", closeFrame(1001, "going"), websocket.CloseGoingAway},
		{"close 3000 echoed", closeFrame(3000, ""), 3000},
		{"close 4999 echoed", closeFrame(4999, "é"), 4999},
	}
	for _, tt := range tests {
		c, raw := rawDial(t, tf.url)
		if _, err := raw.Write(tt.bytes); err != nil {
			t.Fatal(err)
		}
		_, _, err := c.NextReader()
		if !websocket.IsCloseError(err, tt.code) {
			t.Errorf("%s: %v, want close %d", tt.name, err, tt.code)
		}
	}
}

func TestClientCloseIsEchoed(t *testing.T) {
	tf := startFeed(t, nil)
	c := dial(t, tf.url)
	msg := websocket.FormatCloseMessage(websocket.CloseNormalClosure, "bye")
	if err := c.c.WriteControl(websocket.CloseMessage, msg, time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if code := c.closeCode(); code != websocket.CloseNormalClosure {
		t.Fatalf("close code %d, want 1000", code)
	}
}

// With a client that reads everything, the summary's sent is exactly what
// arrived: every tick counted was written before the close frame.
func TestSummaryMatchesReceived(t *testing.T) {
	tf := startFeed(t, func(c *Config) { c.Symbols, c.Rate = 5, 4000 })
	c := dial(t, tf.url)
	c.subscribe(symbolList(tf.Feed, 0, 1, 2, 3, 4))
	got := make([]int64, 5)
	count := func(msg []byte) {
		i, _ := tf.uni.lookup(decode(t, msg).Symbol)
		got[i]++
	}
	for _, ev := range c.prices(2000) {
		count([]byte(ev.raw))
	}
	summary := make(chan Summary, 1)
	go func() { summary <- tf.stop() }()
	for {
		msg, err := c.read()
		if err != nil {
			if !websocket.IsCloseError(err, websocket.CloseGoingAway) {
				t.Fatalf("ended with %v, want close 1001", err)
			}
			break
		}
		count(msg)
	}
	sum := <-summary
	for i := range got {
		if sum.Sent[i] != got[i] {
			t.Fatalf("sent %v, received %v", sum.Sent, got)
		}
	}
	if sum.Connections != 1 || sum.Behind != 0 || sum.Drops != 0 || sum.Symbols != 5 {
		t.Fatalf("summary %+v", sum)
	}
}

func TestExhaustedSymbolsStop(t *testing.T) {
	tf := startFeed(t, func(c *Config) { c.Symbols = 3 }, func(f *Feed) { f.pump.(*synthPump).limit = 5 })
	c := dial(t, tf.url)
	c.subscribe(symbolList(tf.Feed, 0, 1, 2))
	c.prices(15)
	time.Sleep(100 * time.Millisecond)
	if extra := c.sync(); len(extra) != 0 {
		t.Fatalf("%d ticks after every symbol sent its limit", len(extra))
	}
	if sum := tf.stop(); sum.Exhausted != 3 || sum.Sent[0] != 5 || sum.Sent[2] != 5 {
		t.Fatalf("exhausted %d, sent %v; want 3 and 5 each", sum.Exhausted, sum.Sent)
	}
}
