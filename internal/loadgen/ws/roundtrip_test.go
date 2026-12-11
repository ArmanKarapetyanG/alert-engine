package ws

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestAppendHeaderSizes(t *testing.T) {
	tests := []struct {
		n    int
		want []byte
	}{
		{0, []byte{0x81, 0}},
		{125, []byte{0x81, 125}},
		{126, []byte{0x81, 126, 0, 126}},
		{65535, []byte{0x81, 126, 0xff, 0xff}},
		{65536, []byte{0x81, 127, 0, 0, 0, 0, 0, 1, 0, 0}},
	}
	for _, tt := range tests {
		if got := AppendHeader(nil, OpText, tt.n); !bytes.Equal(got, tt.want) {
			t.Errorf("AppendHeader(%d) = %x, want %x", tt.n, got, tt.want)
		}
		if tt.n >= 1<<16 {
			continue
		}
		buf := append(make([]byte, Reserve), bytes.Repeat([]byte("p"), tt.n)...)
		if got := Seal(buf, OpText); !bytes.Equal(got, AppendFrame(nil, OpText, buf[Reserve:])) {
			t.Errorf("Seal(%d) = % x..., want the AppendFrame bytes", tt.n, got[:min(len(got), 6)])
		}
	}
	if got := AppendClose(nil, CloseGoingAway, ""); !bytes.Equal(got, []byte{0x88, 2, 0x03, 0xe9}) {
		t.Errorf("AppendClose = %x", got)
	}
}

// echo is a server built only from this package: it reads client messages
// with Reader and sends them back with AppendFrame.
func echo(w http.ResponseWriter, r *http.Request) {
	nc, br, err := Upgrade(w, r)
	if err != nil {
		return
	}
	defer nc.Close()
	rd := NewReader(br, MaxMessage)
	for {
		op, p, err := rd.Next()
		if err != nil {
			var pe *ProtocolError
			if errors.As(err, &pe) {
				_, _ = nc.Write(AppendClose(nil, pe.Code, pe.Reason))
				Linger(nc, br, time.Second)
			}
			return
		}
		switch op {
		case OpPing:
			_, err = nc.Write(AppendFrame(nil, OpPong, p))
		case OpClose:
			_, _ = nc.Write(AppendClose(nil, CloseNormal, ""))
			Linger(nc, br, time.Second)
			return
		case OpText, OpBinary:
			_, err = nc.Write(AppendFrame(nil, op, p))
		}
		if err != nil {
			return
		}
	}
}

func dial(t *testing.T, url string) *websocket.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var d websocket.Dialer // zero Dialer: no proxy from the environment
	c, _, err := d.DialContext(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))

	return c
}

// gorilla is the independent implementation on the other end: its client
// masks and fragments what it writes, and checks every server frame it reads.
func TestRoundTripWithGorilla(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(echo))
	defer srv.Close()
	c := dial(t, "ws"+srv.URL[len("http"):])
	for _, n := range []int{0, 125, 126, 65535, 65536} {
		payload := bytes.Repeat([]byte{'a' + byte(n%26)}, n)
		if err := c.WriteMessage(websocket.TextMessage, payload); err != nil {
			t.Fatal(err)
		}
		op, r, err := c.NextReader()
		if err != nil {
			t.Fatalf("length %d: %v", n, err)
		}
		back, err := io.ReadAll(r)
		if err != nil || op != websocket.TextMessage || !bytes.Equal(back, payload) {
			t.Fatalf("length %d: got op %d, %d bytes, %v", n, op, len(back), err)
		}
	}
	pong := make(chan string, 1)
	c.SetPongHandler(func(data string) error { pong <- data; return nil })
	if err := c.WriteControl(websocket.PingMessage, []byte("are you there"), time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := c.WriteMessage(websocket.TextMessage, []byte("after ping")); err != nil {
		t.Fatal(err)
	}
	if _, p, err := c.ReadMessage(); err != nil || string(p) != "after ping" {
		t.Fatalf("read %q, %v", p, err)
	}
	if got := <-pong; got != "are you there" {
		t.Fatalf("pong %q", got)
	}
}

func TestOversizedMessageClosesWith1009(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(echo))
	defer srv.Close()
	c := dial(t, "ws"+srv.URL[len("http"):])
	if err := c.WriteMessage(websocket.TextMessage, make([]byte, MaxMessage+1)); err != nil {
		t.Fatal(err)
	}
	_, _, err := c.NextReader()
	if !websocket.IsCloseError(err, websocket.CloseMessageTooBig) {
		t.Fatalf("got %v, want close 1009", err)
	}
}
