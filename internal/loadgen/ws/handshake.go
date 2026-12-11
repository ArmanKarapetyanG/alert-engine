// Package ws is the server side of RFC 6455 for the mock feed: the opening
// handshake, server frames and a reader of client frames. It exists because
// the feed must batch many frames into one socket write (SPEC §14.1), and a
// general-purpose library writes one message per call. No extensions, no
// subprotocols.
package ws

import (
	"bufio"
	"crypto/sha1"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"
)

// WriteTimeout bounds every write the feed makes to a client.
const WriteTimeout = 10 * time.Second

// acceptGUID is the fixed string of RFC 6455 §1.3.
const acceptGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

// AcceptKey is the Sec-WebSocket-Accept value for a Sec-WebSocket-Key.
func AcceptKey(key string) string {
	sum := sha1.Sum([]byte(key + acceptGUID))

	return base64.StdEncoding.EncodeToString(sum[:])
}

// Check validates an opening handshake (RFC 6455 §4.2.1). On failure it
// returns the HTTP status to refuse with: 400 for a request that is not an
// upgrade or is malformed, 405 for a method other than GET, 426 for a
// protocol version other than 13.
func Check(r *http.Request) (int, error) {
	if !hasToken(r.Header, "Upgrade", "websocket") || !hasToken(r.Header, "Connection", "upgrade") {
		return http.StatusBadRequest, errors.New("not a websocket upgrade request")
	}
	if !r.ProtoAtLeast(1, 1) {
		return http.StatusBadRequest, errors.New("websocket needs HTTP/1.1")
	}
	if r.Method != http.MethodGet {
		return http.StatusMethodNotAllowed, errors.New("websocket upgrade must use GET")
	}
	if v := r.Header.Get("Sec-WebSocket-Version"); v != "13" {
		return http.StatusUpgradeRequired, fmt.Errorf("websocket version %q, want 13", v)
	}
	key, err := base64.StdEncoding.DecodeString(r.Header.Get("Sec-WebSocket-Key"))
	if err != nil || len(key) != 16 {
		return http.StatusBadRequest, errors.New("Sec-WebSocket-Key is not 16 bytes in base64")
	}

	return 0, nil
}

// Refuse answers a failed Check with its status and the headers RFC 6455
// asks for, and closes the connection after the answer: a client whose
// upgrade failed has nothing more to ask, and an idle keep-alive connection
// would hold a goroutine and a socket.
func Refuse(w http.ResponseWriter, status int, err error) {
	switch status {
	case http.StatusUpgradeRequired:
		w.Header().Set("Sec-WebSocket-Version", "13")
	case http.StatusMethodNotAllowed:
		w.Header().Set("Allow", http.MethodGet)
	}
	w.Header().Set("Connection", "close")
	http.Error(w, err.Error(), status)
}

// Upgrade checks r, hijacks the connection and answers 101. The returned
// reader holds any bytes the client sent right after the handshake and must
// be used for all reads. Writes go to the net.Conn.
func Upgrade(w http.ResponseWriter, r *http.Request) (net.Conn, *bufio.Reader, error) {
	if status, err := Check(r); err != nil {
		Refuse(w, status, err)
		return nil, nil, err
	}
	nc, rw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		http.Error(w, "websocket: cannot take over the connection", http.StatusInternalServerError)
		return nil, nil, err
	}
	response := "HTTP/1.1 101 Switching Protocols\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Accept: " + AcceptKey(r.Header.Get("Sec-WebSocket-Key")) + "\r\n\r\n"
	if err = nc.SetWriteDeadline(time.Now().Add(WriteTimeout)); err == nil {
		_, err = io.WriteString(nc, response)
	}
	if err != nil {
		_ = nc.Close()
		return nil, nil, err
	}

	return nc, rw.Reader, nil
}

// maxLinger bounds what Linger reads from a client that keeps sending.
const maxLinger = 1 << 20

// Linger closes nc after a close frame went out: it shuts the write side,
// then reads and discards what the client still sends, for at most d. Closing
// with unread bytes in the socket makes the kernel send a reset, which can
// destroy the close frame before the client reads it.
func Linger(nc net.Conn, r io.Reader, d time.Duration) {
	if cw, ok := nc.(interface{ CloseWrite() error }); ok {
		_ = cw.CloseWrite()
	}
	_ = nc.SetReadDeadline(time.Now().Add(d))
	_, _ = io.Copy(io.Discard, io.LimitReader(r, maxLinger))
	_ = nc.Close()
}

// hasToken reports whether a comma-separated header contains token, ignoring
// case, across all lines of that header.
func hasToken(h http.Header, name, token string) bool {
	for _, line := range h.Values(name) {
		for part := range strings.SplitSeq(line, ",") {
			if strings.EqualFold(strings.TrimSpace(part), token) {
				return true
			}
		}
	}

	return false
}
