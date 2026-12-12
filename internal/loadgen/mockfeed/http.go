package mockfeed

import (
	"bufio"
	"crypto/subtle"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/ws"
)

// authError is the live feed's answer to a bad key: HTTP 200, no upgrade.
const authError = `{"code":401,"message":"Invalid API key","status":"error"}`

// ServeHTTP serves GET /status and, on every other path, the WebSocket. A refused
// request loses its connection, so refused clients cannot pile up outside --max-conns.
func (f *Feed) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/status" {
		f.serveStatus(w, r)
		return
	}
	if !f.authorized(r) {
		refuseKey(w)
		return
	}
	if status, err := ws.CheckUpgrade(r); err != nil {
		ws.RefuseUpgrade(w, status, err)
		return
	}
	if !f.registry.reserve() {
		refuseOverLimit(w)
		return
	}
	socket, reader, err := ws.Upgrade(w, r)
	if err != nil {
		f.registry.release()
		return
	}
	c := newConn(socket, reader)
	if !f.registry.register(c, f.cfg.Firehose) {
		refuseStopped(socket, reader)
		return
	}
	f.stats.connections.Add(1)
	go f.writeLoop(c)
	f.readLoop(c)
}

func (f *Feed) serveStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)

		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(f.status(time.Now()))
}

// authorized takes the key as the live feed does: in ?apikey= or the X-TD-APIKEY header.
func (f *Feed) authorized(r *http.Request) bool {
	if f.cfg.APIKey == "" {
		return true
	}
	want := []byte(f.cfg.APIKey)
	for _, key := range []string{r.URL.Query().Get("apikey"), r.Header.Get("X-TD-APIKEY")} {
		if subtle.ConstantTimeCompare([]byte(key), want) == 1 {
			return true
		}
	}

	return false
}

func refuseKey(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Connection", "close")
	_, _ = io.WriteString(w, authError)
}

func refuseOverLimit(w http.ResponseWriter) {
	w.Header().Set("Connection", "close")
	http.Error(w, "too many connections", http.StatusServiceUnavailable)
}

// refuseStopped writes the close frame straight to the socket: the connection has no writer yet.
func refuseStopped(socket net.Conn, reader *bufio.Reader) {
	_ = socket.SetWriteDeadline(time.Now().Add(lingerTime))
	_, _ = socket.Write(ws.AppendClose(nil, ws.CloseGoingAway, stoppedReason))
	ws.Linger(socket, reader, lingerTime)
}
