// Package ws is the server side of RFC 6455 for the mock feed, without
// extensions or subprotocols. It exists because the feed must batch many
// frames into one socket write (SPEC §14.1).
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

const (
	protocolVersion = "13"
	keySize         = 16
	// acceptGUID is the fixed string of RFC 6455 §1.3.
	acceptGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
)

const maxLingerBytes = 1 << 20

// Upgrade checks r, hijacks the connection and answers 101. The returned
// reader must be used for all reads; on error Upgrade has already answered
// the client or closed the connection.
func Upgrade(w http.ResponseWriter, r *http.Request) (net.Conn, *bufio.Reader, error) {
	if status, err := CheckUpgrade(r); err != nil {
		RefuseUpgrade(w, status, err)
		return nil, nil, err
	}
	nc, rw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		http.Error(w, "websocket: cannot take over the connection", http.StatusInternalServerError)
		return nil, nil, err
	}
	if err := switchProtocols(nc, r.Header.Get("Sec-WebSocket-Key")); err != nil {
		_ = nc.Close()
		return nil, nil, err
	}

	return nc, rw.Reader, nil
}

// CheckUpgrade validates an opening handshake (RFC 6455 §4.2.1). On failure
// it returns the HTTP status to refuse with.
func CheckUpgrade(r *http.Request) (int, error) {
	if !hasToken(r.Header, "Upgrade", "websocket") || !hasToken(r.Header, "Connection", "upgrade") {
		return http.StatusBadRequest, errors.New("not a websocket upgrade request")
	}
	if !r.ProtoAtLeast(1, 1) {
		return http.StatusBadRequest, errors.New("websocket needs HTTP/1.1")
	}
	if r.Method != http.MethodGet {
		return http.StatusMethodNotAllowed, errors.New("websocket upgrade must use GET")
	}
	if version := r.Header.Get("Sec-WebSocket-Version"); version != protocolVersion {
		return http.StatusUpgradeRequired, fmt.Errorf("websocket version %q, want %s", version, protocolVersion)
	}
	key, err := base64.StdEncoding.DecodeString(r.Header.Get("Sec-WebSocket-Key"))
	if err != nil || len(key) != keySize {
		return http.StatusBadRequest, errors.New("Sec-WebSocket-Key is not 16 bytes in base64")
	}

	return 0, nil
}

// RefuseUpgrade answers a failed CheckUpgrade with its status and the headers
// RFC 6455 asks for, and closes the connection after the answer.
func RefuseUpgrade(w http.ResponseWriter, status int, err error) {
	switch status {
	case http.StatusUpgradeRequired:
		w.Header().Set("Sec-WebSocket-Version", protocolVersion)
	case http.StatusMethodNotAllowed:
		w.Header().Set("Allow", http.MethodGet)
	}
	w.Header().Set("Connection", "close")
	http.Error(w, err.Error(), status)
}

func switchProtocols(nc net.Conn, key string) error {
	response := "HTTP/1.1 101 Switching Protocols\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Accept: " + AcceptKey(key) + "\r\n\r\n"
	if err := nc.SetWriteDeadline(time.Now().Add(WriteTimeout)); err != nil {
		return err
	}
	_, err := io.WriteString(nc, response)

	return err
}

// AcceptKey is the Sec-WebSocket-Accept value for a Sec-WebSocket-Key.
func AcceptKey(key string) string {
	sum := sha1.Sum([]byte(key + acceptGUID))

	return base64.StdEncoding.EncodeToString(sum[:])
}

// Linger closes nc after discarding what the client sends for at most d:
// unread bytes would make the kernel send a reset that destroys the close frame.
func Linger(nc net.Conn, r io.Reader, d time.Duration) {
	if cw, ok := nc.(interface{ CloseWrite() error }); ok {
		_ = cw.CloseWrite()
	}
	_ = nc.SetReadDeadline(time.Now().Add(d))
	_, _ = io.Copy(io.Discard, io.LimitReader(r, maxLingerBytes))
	_ = nc.Close()
}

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
