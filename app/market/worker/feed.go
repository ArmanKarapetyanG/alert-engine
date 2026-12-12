// Package worker runs the Twelve Data WebSocket price feed: it keeps one
// connection, follows the wanted symbol set and turns price events into ticks.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/ArmanKarapetyanG/alert-engine/app/market"
)

const (
	minBackoff        = 500 * time.Millisecond
	maxBackoff        = 10 * time.Second
	heartbeatInterval = 10 * time.Second
	readTimeout       = 30 * time.Second
	writeTimeout      = 10 * time.Second
	handshakeTimeout  = 10 * time.Second
	readLimit         = 1 << 20
	// syncInterval keeps subscription changes at one subscribe/unsubscribe pair per 2 s: the feed takes 100 client events a minute.
	syncInterval = 2 * time.Second
	// maxLoggedFails bounds the symbol names in one subscribe-status log line.
	maxLoggedFails = 20
	// maxListedRejected bounds the rejected symbol names in a Status.
	maxListedRejected = 100
)

var (
	ticksTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "alertd_feed_ticks_total", Help: "Price events received from the WebSocket feed.",
	})
	ignoredTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "alertd_feed_ignored_frames_total", Help: "Feed frames that were not usable price events.",
	})
	reconnectsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "alertd_feed_reconnects_total", Help: "Connections to the WebSocket feed that ended and were retried.",
	})
	connectedGauge = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "alertd_feed_connected", Help: "1 while the WebSocket feed is connected.",
	})
)

// Config locates the feed.
type Config struct {
	URL    string // wss://ws.twelvedata.com/v1/quotes/price, or the mock
	APIKey string // sent in the X-TD-APIKEY header; empty for the mock
}

// Status is what the feed reports about itself.
type Status struct {
	Connected  bool
	Subscribed int       // symbols sent to the feed and not refused
	Rejected   []string  // symbols the feed refused, sorted, at most maxListedRejected
	LastTick   time.Time // arrival of the latest price event; zero before the first
}

// subscriptions is the part of Status the writer of a session owns.
type subscriptions struct {
	subscribed int
	rejected   []string
}

// Feed keeps the WebSocket connection and sends every price event to its out channel.
type Feed struct {
	cfg           Config
	symbols       func() []string
	changed       <-chan struct{}
	out           chan<- market.Tick
	logger        *slog.Logger
	connected     atomic.Bool
	lastTick      atomic.Int64 // Unix ns
	subscriptions atomic.Pointer[subscriptions]
}

// New returns a feed; symbols returns the wanted set and a receive on changed means that set changed.
func New(cfg Config, symbols func() []string, changed <-chan struct{}, out chan<- market.Tick, logger *slog.Logger) *Feed {
	return &Feed{cfg: cfg, symbols: symbols, changed: changed, out: out, logger: logger}
}

// Status returns a snapshot; it is safe to call from any goroutine.
func (f *Feed) Status() Status {
	status := Status{Connected: f.connected.Load()}
	if subs := f.subscriptions.Load(); subs != nil {
		status.Subscribed, status.Rejected = subs.subscribed, subs.rejected
	}
	if ns := f.lastTick.Load(); ns != 0 {
		status.LastTick = time.Unix(0, ns)
	}

	return status
}

// Run connects and reconnects until ctx ends, then returns nil.
func (f *Feed) Run(ctx context.Context) error {
	backoff := minBackoff
	for {
		delivered, err := f.session(ctx)
		select {
		case <-ctx.Done():
			return nil
		default:
		}
		if delivered {
			backoff = minBackoff
		}
		reconnectsTotal.Inc()
		f.logger.Warn("feed disconnected", "err", err, "retry_in", backoff)

		wait := time.NewTimer(backoff)
	waiting:
		for {
			select {
			case <-ctx.Done():
				wait.Stop()
				return nil
			case <-f.changed: // the next session subscribes the full set anyway
			case <-wait.C:
				break waiting
			}
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

// session runs one connection; delivered reports whether it read at least one frame.
func (f *Feed) session(ctx context.Context) (bool, error) {
	header := http.Header{}
	if f.cfg.APIKey != "" {
		header.Set("X-TD-APIKEY", f.cfg.APIKey)
	}
	dialer := websocket.Dialer{Proxy: http.ProxyFromEnvironment, HandshakeTimeout: handshakeTimeout}
	conn, resp, err := dialer.DialContext(ctx, f.cfg.URL, header)
	if resp != nil {
		defer func() { _ = resp.Body.Close() }()
	}
	if errors.Is(err, websocket.ErrBadHandshake) && resp != nil {
		body, _ := io.ReadAll(resp.Body) // gorilla already buffered at most 1 KiB of it
		var r refusal
		if json.Unmarshal(body, &r) == nil && r.Message != "" {
			return false, fmt.Errorf("upgrade refused: HTTP %d, code %d: %s", resp.StatusCode, r.Code, r.Message)
		}
		return false, fmt.Errorf("upgrade refused: HTTP %d", resp.StatusCode)
	}
	if err != nil {
		return false, fmt.Errorf("dial: %w", err)
	}
	conn.SetReadLimit(readLimit)

	f.connected.Store(true)
	connectedGauge.Set(1)
	f.logger.Info("feed connected")
	defer func() {
		f.connected.Store(false)
		connectedGauge.Set(0)
	}()

	readCtx, stopRead := context.WithCancel(ctx)
	var delivered atomic.Bool
	var readErr error
	fails := make(chan []string, 1)
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		readErr = f.read(readCtx, conn, &delivered, fails)
	}()

	err = f.write(ctx, conn, readDone, fails)

	stopRead()
	_ = conn.Close() // unblocks the reader
	<-readDone
	if err == nil {
		err = readErr
	}

	return delivered.Load(), err
}

// read is the only reader of conn: it sends ticks to out and rejected symbols to fails.
func (f *Feed) read(ctx context.Context, conn *websocket.Conn, delivered *atomic.Bool, fails chan<- []string) error {
	for {
		_ = conn.SetReadDeadline(time.Now().Add(readTimeout))
		_, payload, err := conn.ReadMessage()
		if err != nil {
			return fmt.Errorf("read: %w", err)
		}
		delivered.Store(true)

		var frame serverFrame
		if json.Unmarshal(payload, &frame) != nil {
			ignoredTotal.Inc()
			continue
		}
		if frame.Event == "subscribe-status" {
			if len(frame.Fails) == 0 {
				continue
			}
			names := make([]string, 0, len(frame.Fails))
			for _, fail := range frame.Fails {
				names = append(names, fail.Symbol)
			}
			select {
			case fails <- names:
			case <-ctx.Done():
				return nil
			}
			continue
		}
		tick, ok := frame.tick()
		if !ok {
			ignoredTotal.Inc()
			continue
		}

		ticksTotal.Inc()
		tick.Arrived = time.Now().UTC()
		f.lastTick.Store(tick.Arrived.UnixNano())
		select {
		case f.out <- tick: // a full out blocks the reader: that is the feed's bound
		case <-ctx.Done():
			return nil
		}
	}
}

// write is the only writer of conn: subscriptions, heartbeats and the coalescing of set changes.
func (f *Feed) write(ctx context.Context, conn *websocket.Conn, readDone <-chan struct{}, fails <-chan []string) error {
	send := func(payload []byte) error {
		_ = conn.SetWriteDeadline(time.Now().Add(writeTimeout))
		return conn.WriteMessage(websocket.TextMessage, payload)
	}
	sent := map[string]bool{}     // bounded by the wanted set
	rejected := map[string]bool{} // bounded by what was sent; forgotten at reconnect
	report := func() {
		names := slices.Sorted(maps.Keys(rejected))
		f.subscriptions.Store(&subscriptions{subscribed: len(sent), rejected: names[:min(len(names), maxListedRejected)]})
	}
	var lastSync time.Time
	sync := func() error {
		lastSync = time.Now()
		wanted := map[string]bool{}
		var add, remove []string
		for _, s := range f.symbols() {
			if market.IsEval(s) || wanted[s] {
				continue
			}
			wanted[s] = true
			if !sent[s] && !rejected[s] {
				add = append(add, s)
			}
		}
		for s := range sent {
			if !wanted[s] {
				remove = append(remove, s)
			}
		}

		if len(add) > 0 {
			if err := send(subscriptionMessage("subscribe", strings.Join(add, ","))); err != nil {
				return err
			}
			for _, s := range add {
				sent[s] = true
			}
		}
		if len(remove) > 0 {
			if err := send(subscriptionMessage("unsubscribe", strings.Join(remove, ","))); err != nil {
				return err
			}
			for _, s := range remove {
				delete(sent, s)
			}
		}
		report()

		return nil
	}

	if err := sync(); err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}

	heartbeat := time.NewTicker(heartbeatInterval)
	defer heartbeat.Stop()
	var due <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			_ = conn.WriteControl(websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(time.Second))
			return nil
		case <-readDone:
			return nil // session reports the reader's error
		case <-heartbeat.C:
			if err := send(heartbeatMessage); err != nil {
				return fmt.Errorf("heartbeat: %w", err)
			}
		case <-f.changed:
			if due != nil {
				continue
			}
			due = time.After(max(0, syncInterval-time.Since(lastSync)))
		case <-due:
			due = nil
			if err := sync(); err != nil {
				return fmt.Errorf("subscribe: %w", err)
			}
		case names := <-fails:
			for _, s := range names {
				rejected[s] = true
				delete(sent, s)
			}
			report()
			f.logger.Warn("feed rejected symbols", "count", len(names), "symbols", names[:min(len(names), maxLoggedFails)])
		}
	}
}
