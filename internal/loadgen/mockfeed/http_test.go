package mockfeed

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

// exchange sends one raw HTTP request on a new connection and reads the
// response; the connection stays open for the caller.
func exchange(t *testing.T, tf *testFeed, req string) (*http.Response, net.Conn, *bufio.Reader) {
	t.Helper()
	nc, err := net.Dial("tcp", strings.TrimPrefix(tf.http, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { nc.Close() })
	if _, err = io.WriteString(nc, req); err != nil {
		t.Fatal(err)
	}
	_ = nc.SetReadDeadline(time.Now().Add(5 * time.Second))
	br := bufio.NewReader(nc)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = io.Copy(io.Discard, resp.Body); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	return resp, nc, br
}

// closedWithin reports whether the server closes the connection within d,
// sending nothing more.
func closedWithin(nc net.Conn, br *bufio.Reader, d time.Duration) bool {
	_ = nc.SetReadDeadline(time.Now().Add(d))
	_, err := br.ReadByte()

	return err == io.EOF
}

// A refused request loses its connection: the client has nothing more to
// ask, and refused clients kept alive would pile up outside --max-conns.
func TestRefusedRequestsLoseTheirConnection(t *testing.T) {
	tf := startFeed(t, func(c *Config) { c.APIKey, c.MaxConns = "k", 1 })
	dial(t, tf.url+"?apikey=k") // takes the only slot
	upgrade := "Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
	tests := []struct {
		name, req string
		code      int
	}{
		{"not an upgrade", "GET /?apikey=k HTTP/1.1\r\nHost: x\r\n\r\n", 400},
		{"wrong version", "GET /?apikey=k HTTP/1.1\r\nHost: x\r\n" + upgrade + "Sec-WebSocket-Version: 8\r\n\r\n", 426},
		{"over --max-conns", "GET /?apikey=k HTTP/1.1\r\nHost: x\r\n" + upgrade + "Sec-WebSocket-Version: 13\r\n\r\n", 503},
		{"no API key", "GET / HTTP/1.1\r\nHost: x\r\n" + upgrade + "Sec-WebSocket-Version: 13\r\n\r\n", 200},
	}
	for _, tt := range tests {
		resp, nc, br := exchange(t, tf, tt.req)
		if resp.StatusCode != tt.code || !resp.Close { // Close: the response said Connection: close
			t.Errorf("%s: %d, Connection: close %v; want %d, true", tt.name, resp.StatusCode, resp.Close, tt.code)
		}
		if !closedWithin(nc, br, time.Second) {
			t.Errorf("%s: the connection is still open after the refusal", tt.name)
		}
	}
}

// An idle keep-alive connection is closed after the idle timeout (15 s in a
// run; shortened here): before, an HTTP client that never closed its
// connections kept a goroutine and a socket each for the whole run.
func TestIdleHTTPConnectionsAreClosed(t *testing.T) {
	tf := startFeed(t, nil, func(f *Feed) { f.httpIdle = 200 * time.Millisecond })
	resp, nc, br := exchange(t, tf, "GET /status HTTP/1.1\r\nHost: x\r\n\r\n")
	if resp.StatusCode != http.StatusOK || resp.Close {
		t.Fatalf("/status: %d, close %v; want 200 kept alive", resp.StatusCode, resp.Close)
	}
	begin := time.Now()
	if !closedWithin(nc, br, 2*time.Second) {
		t.Fatal("an idle keep-alive connection is still open after 2 s")
	}
	if idle := time.Since(begin); idle < 100*time.Millisecond {
		t.Fatalf("closed after %v idle, before the idle timeout", idle)
	}
}
