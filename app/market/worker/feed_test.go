package worker

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/ArmanKarapetyanG/alert-engine/app/market"
)

// fakeFeed speaks the frames of docs/TD_API.md section 8: it rejects symbols starting with BAD/
// and sends one price event per subscribed symbol every 10 ms.
type fakeFeed struct {
	subscribes chan []string
	mu         sync.Mutex
	conns      []*websocket.Conn
}

func (s *fakeFeed) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	upgrader := websocket.Upgrader{}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	s.mu.Lock()
	s.conns = append(s.conns, conn)
	s.mu.Unlock()

	var writeMu sync.Mutex
	var subMu sync.Mutex
	subs := map[string]bool{}
	write := func(v any) {
		payload, _ := json.Marshal(v)
		writeMu.Lock()
		defer writeMu.Unlock()
		_ = conn.WriteMessage(websocket.TextMessage, payload)
	}
	done := make(chan struct{})
	defer close(done)
	go func() {
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
			}
			subMu.Lock()
			names := make([]string, 0, len(subs))
			for name := range subs {
				names = append(names, name)
			}
			subMu.Unlock()
			for _, name := range names {
				write(map[string]any{"event": "price", "symbol": name, "price": 1.5, "timestamp": 1700000000.5})
			}
		}
	}()

	for {
		_, payload, err := conn.ReadMessage()
		if err != nil {
			_ = conn.Close()
			return
		}
		var msg struct {
			Action string `json:"action"`
			Params struct {
				Symbols string `json:"symbols"`
			} `json:"params"`
		}
		_ = json.Unmarshal(payload, &msg)
		if msg.Action != "subscribe" {
			continue
		}
		names := strings.Split(msg.Params.Symbols, ",")
		s.subscribes <- names
		var fails []map[string]string
		subMu.Lock()
		for _, name := range names {
			if strings.HasPrefix(name, "BAD/") {
				fails = append(fails, map[string]string{"symbol": name})
			} else {
				subs[name] = true
			}
		}
		subMu.Unlock()
		write(map[string]any{"event": "subscribe-status", "status": "ok", "success": []any{}, "fails": fails})
	}
}

func (s *fakeFeed) drop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.conns {
		_ = c.NetConn().Close()
	}
	s.conns = nil
}

func TestFeed(t *testing.T) {
	started := time.Now()
	server := &fakeFeed{subscribes: make(chan []string, 16)}
	httpServer := httptest.NewServer(server)
	defer httpServer.Close()

	var mu sync.Mutex
	wanted := []string{"A/B", "BAD/X"}
	symbols := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return wanted
	}
	changed := make(chan struct{})
	out := make(chan market.Tick, 1024)
	feed := New(Config{URL: "ws" + strings.TrimPrefix(httpServer.URL, "http")}, symbols, changed, out,
		slog.New(slog.NewTextHandler(io.Discard, nil)))

	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- feed.Run(ctx) }()

	expectSubscribe := func(want []string) {
		t.Helper()
		select {
		case got := <-server.subscribes:
			if !slices.Equal(got, want) {
				t.Fatalf("subscribe %v, want %v", got, want)
			}
		case <-time.After(4 * time.Second):
			t.Fatalf("no subscribe %v", want)
		}
	}
	expectTick := func(symbol string) {
		t.Helper()
		deadline := time.After(4 * time.Second)
		for {
			select {
			case tick := <-out:
				if tick.Symbol != symbol {
					continue
				}
				// The event's timestamp stays the tick's time; its moment is when it was read.
				if tick.Arrived.Before(started) || tick.Arrived.After(time.Now()) {
					t.Fatalf("tick arrived at %s, want between the start of the test and now", tick.Arrived)
				}
				tick.Arrived = time.Time{}
				want := market.Tick{Symbol: symbol, Price: 1.5, Time: time.Date(2023, 11, 14, 22, 13, 20, 500_000_000, time.UTC)}
				if tick != want {
					t.Fatalf("tick %+v, want %+v", tick, want)
				}
				return
			case <-deadline:
				t.Fatalf("no tick of %s", symbol)
			}
		}
	}

	expectSubscribe([]string{"A/B", "BAD/X"})
	expectTick("A/B")

	mu.Lock()
	wanted = []string{"A/B", "BAD/X", "C/D"}
	mu.Unlock()
	changed <- struct{}{}
	expectSubscribe([]string{"C/D"}) // BAD/X was rejected and is not sent again
	expectTick("C/D")

	server.drop()
	expectSubscribe([]string{"A/B", "BAD/X", "C/D"})
	for len(out) > 0 {
		<-out
	}
	expectTick("C/D")
	// The writer goroutine records the refusal after the reader saw it: wait for it.
	deadline := time.Now().Add(2 * time.Second)
	for {
		status := feed.Status()
		if status.Connected && status.Subscribed == 2 && slices.Equal(status.Rejected, []string{"BAD/X"}) && !status.LastTick.IsZero() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("status after reconnect %+v, want connected, 2 subscribed, BAD/X rejected, a last tick", status)
		}
		time.Sleep(10 * time.Millisecond)
	}

	cancel()
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
}
