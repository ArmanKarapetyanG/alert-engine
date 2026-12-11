package ws

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestAcceptKeyRFCSample(t *testing.T) {
	// RFC 6455 §1.3.
	if got := AcceptKey("dGhlIHNhbXBsZSBub25jZQ=="); got != "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=" {
		t.Fatalf("AcceptKey = %q", got)
	}
}

func TestCheck(t *testing.T) {
	valid := map[string]string{
		"Upgrade":               "websocket",
		"Connection":            "Upgrade",
		"Sec-WebSocket-Version": "13",
		"Sec-WebSocket-Key":     "dGhlIHNhbXBsZSBub25jZQ==",
	}
	tests := []struct {
		name   string
		method string
		change map[string]string // "" deletes the header
		want   int
	}{
		{name: "valid", want: 0},
		{name: "token list and case", change: map[string]string{"Connection": "keep-alive, UPGRADE", "Upgrade": "WebSocket"}, want: 0},
		{name: "plain GET", change: map[string]string{"Upgrade": "", "Connection": ""}, want: 400},
		{name: "no upgrade token", change: map[string]string{"Connection": "keep-alive"}, want: 400},
		{name: "other upgrade", change: map[string]string{"Upgrade": "h2c"}, want: 400},
		{name: "POST", method: http.MethodPost, want: 405},
		{name: "version 8", change: map[string]string{"Sec-WebSocket-Version": "8"}, want: 426},
		{name: "no version", change: map[string]string{"Sec-WebSocket-Version": ""}, want: 426},
		{name: "no key", change: map[string]string{"Sec-WebSocket-Key": ""}, want: 400},
		{name: "short key", change: map[string]string{"Sec-WebSocket-Key": "c2hvcnQ="}, want: 400},
		{name: "not base64", change: map[string]string{"Sec-WebSocket-Key": "!!!!!!!!!!!!!!!!!!!!!!=="}, want: 400},
	}
	for _, tt := range tests {
		method := tt.method
		if method == "" {
			method = http.MethodGet
		}
		r := httptest.NewRequest(method, "/", nil)
		for k, v := range valid {
			r.Header.Set(k, v)
		}
		for k, v := range tt.change {
			if v == "" {
				r.Header.Del(k)
			} else {
				r.Header.Set(k, v)
			}
		}
		status, err := Check(r)
		if status != tt.want {
			t.Errorf("%s: Check = %d (%v), want %d", tt.name, status, err, tt.want)
		}
		if status == 0 {
			continue
		}
		// A refused client gets no keep-alive: its connection would idle.
		w := httptest.NewRecorder()
		Refuse(w, status, err)
		if w.Code != status || w.Header().Get("Connection") != "close" {
			t.Errorf("%s: Refuse answered %d with Connection %q, want %d and close", tt.name, w.Code, w.Header().Get("Connection"), status)
		}
	}
}

// The 101 response is written by hand, so check it byte by byte, and check
// that a frame sent right behind the handshake is not lost in net/http's
// buffer.
func TestUpgradeRawHandshake(t *testing.T) {
	got := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		nc, br, err := Upgrade(w, r)
		if err != nil {
			got <- "upgrade: " + err.Error()
			return
		}
		defer nc.Close()
		op, p, err := NewReader(br, MaxMessage).Next()
		if err != nil || op != OpText {
			got <- "read: " + err.Error()
			return
		}
		got <- string(p)
	}))
	defer srv.Close()

	nc, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	_ = nc.SetDeadline(time.Now().Add(5 * time.Second))
	request := "GET /v1/quotes/price HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
		"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
	if _, err = io.WriteString(nc, request+string(clientFrame(finBit|OpText, []byte("pipelined"), true))); err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(nc)
	var head strings.Builder
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		head.WriteString(line)
		if line == "\r\n" {
			break
		}
	}
	want := "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
		"Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n"
	if head.String() != want {
		t.Fatalf("response:\n%q\nwant\n%q", head.String(), want)
	}
	if msg := <-got; msg != "pipelined" {
		t.Fatalf("server read %q", msg)
	}
}
