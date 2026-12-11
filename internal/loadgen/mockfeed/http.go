package mockfeed

import (
	"crypto/subtle"
	"encoding/json"
	"io"
	"net/http"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/ws"
)

// authError is the live feed's answer to a bad key: HTTP 200, no upgrade.
const authError = `{"code":401,"message":"Invalid API key","status":"error"}`

// ServeHTTP serves GET /status and, on every other path, the WebSocket. A
// refused request also loses its connection (Connection: close): the client
// has nothing more to ask, and keep-alive would let refused clients pile up
// outside --max-conns.
func (f *Feed) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/status" {
		f.serveStatus(w, r)
		return
	}
	if f.cfg.APIKey != "" && !f.authorized(r) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Connection", "close")
		_, _ = io.WriteString(w, authError)
		return
	}
	if status, err := ws.Check(r); err != nil {
		ws.Refuse(w, status, err)
		return
	}
	if !f.reg.reserve() {
		w.Header().Set("Connection", "close")
		http.Error(w, "too many connections", http.StatusServiceUnavailable)
		return
	}
	nc, br, err := ws.Upgrade(w, r)
	if err != nil {
		f.reg.release()
		return
	}
	c := newConn(nc, br)
	if !f.reg.register(c, f.cfg.Firehose) { // the run ended during the handshake: no writer yet
		_ = nc.SetWriteDeadline(time.Now().Add(lingerTime))
		_, _ = nc.Write(ws.AppendClose(nil, ws.CloseGoingAway, "feed stopped"))
		ws.Linger(nc, br, lingerTime)
		return
	}
	f.stats.connections.Add(1)
	go f.writeLoop(c) // serve waits for it before the connection leaves the registry
	f.serve(c)
}

// authorized accepts the key as the live feed does: ?apikey= or the
// X-TD-APIKEY header.
func (f *Feed) authorized(r *http.Request) bool {
	want := []byte(f.cfg.APIKey)
	for _, key := range []string{r.URL.Query().Get("apikey"), r.Header.Get("X-TD-APIKEY")} {
		if subtle.ConstantTimeCompare([]byte(key), want) == 1 {
			return true
		}
	}

	return false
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
