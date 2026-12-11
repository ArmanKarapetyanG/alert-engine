package mockfeed

import (
	"io"
	"net"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// openStuck upgrades, optionally subscribes, and then never reads: once its
// socket buffers fill, every write to it blocks. Its receive buffer is set
// small before connecting, so that happens quickly. Any goroutine may call
// it; the caller closes the connection.
func openStuck(tf *testFeed, symbols string) (net.Conn, error) {
	d := net.Dialer{Control: func(_, _ string, rc syscall.RawConn) error {
		return rc.Control(func(fd uintptr) {
			_ = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, 4096)
		})
	}}
	nc, err := d.Dial("tcp", strings.TrimPrefix(tf.http, "http://"))
	if err != nil {
		return nil, err
	}
	req := "GET / HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
		"Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
	if symbols != "" {
		req += string(frame(0x81, []byte(`{"action":"subscribe","params":{"symbols":"`+symbols+`"}}`), true))
	}
	if _, err = io.WriteString(nc, req); err != nil {
		nc.Close()
		return nil, err
	}

	return nc, nil
}

func stuckClient(t *testing.T, tf *testFeed, symbols string) net.Conn {
	t.Helper()
	nc, err := openStuck(tf, symbols)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { nc.Close() })

	return nc
}

func allSymbols(f *Feed) string { return strings.Join(f.uni.names, ",") }

// A client that stops reading misses frames; it must not hold up the
// others. Before, the one pump goroutine waited on its socket for the 10 s
// write timeout, and every other client heard nothing meanwhile.
func TestSlowClientDoesNotHoldUpOthers(t *testing.T) {
	const rate = 20000
	tf := startFeed(t, func(c *Config) { c.Symbols, c.Rate, c.Firehose = 100, rate, true })
	for range 3 {
		stuckClient(t, tf, "")
	}
	h := dial(t, tf.url)
	start := time.Now()
	last, n, gap := start, 0, time.Duration(0)
	for time.Since(start) < 3*time.Second {
		h.mustRead()
		now := time.Now()
		gap, last = max(gap, now.Sub(last)), now
		n++
	}
	got := float64(n) / time.Since(start).Seconds()
	if gap > 500*time.Millisecond || got < 0.8*rate {
		t.Fatalf("beside 3 clients that do not read: %.0f msg/s, longest silence %v; want about %d/s without a pause", got, gap, rate)
	}
	if conns, _ := tf.reg.usage(); tf.stats.skipped.Load() == 0 || conns != 4 {
		t.Fatalf("skipped %d frames, %d connections: the stuck clients should miss frames and stay connected", tf.stats.skipped.Load(), conns)
	}
}

// A client that stops reading must not freeze the registry. Before, the pump
// held the write locks of a whole batch while it waited on the stuck socket,
// and a subscribe waited for one of those locks while it held the registry
// lock: /status, --drop-conn and new connections then waited for the 10 s
// write timeout. With 10 symbols every batch has both clients. Stuck
// clients keep arriving, since drops remove them.
func TestStuckClientDoesNotFreezeTheRegistry(t *testing.T) {
	tf := startFeed(t, func(c *Config) { c.Symbols, c.Rate, c.DropConn = 10, 100000, 300*time.Millisecond })
	until := time.Now().Add(3 * time.Second)
	var wg sync.WaitGroup
	defer wg.Wait()
	wg.Go(func() {
		for time.Now().Before(until) {
			if nc, err := openStuck(tf, allSymbols(tf.Feed)); err == nil {
				defer nc.Close()
			}
			time.Sleep(400 * time.Millisecond)
		}
	})
	wg.Go(func() { // a healthy client that subscribes often and reconnects after each drop
		for time.Now().Before(until) {
			c, _, err := dialer().Dial(tf.url, nil)
			if err != nil {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			go func() {
				for _, _, err := c.NextReader(); err == nil; _, _, err = c.NextReader() {
				}
			}()
			for time.Now().Before(until) && c.WriteMessage(websocket.TextMessage, []byte(`{"action":"subscribe","params":{"symbols":"SIM/0001"}}`)) == nil {
				time.Sleep(5 * time.Millisecond)
			}
			c.Close()
		}
	})
	var slowest time.Duration
	for time.Now().Before(until) {
		begin := time.Now()
		if resp, err := plainHTTP.Get(tf.http + "/status"); err == nil {
			resp.Body.Close()
		}
		slowest = max(slowest, time.Since(begin))
		time.Sleep(50 * time.Millisecond)
	}
	if drops := tf.stats.drops.Load(); slowest > 500*time.Millisecond || drops < 5 {
		t.Fatalf("with stuck clients: slowest /status %v, %d drops in 3 s of --drop-conn 300ms; want prompt answers and about 10 drops", slowest, drops)
	}
}

// A symbol keeps its share of the rate when the subscribers of the others
// are stuck: their turns are owed, counted as behind, not handed to it.
// Handing them over gave the healthy client's symbol up to a thousand times
// its rate, and made a batch sweep the symbols again and again under the
// registry lock.
func TestStuckClientChangesNoOtherSymbolsRate(t *testing.T) {
	const rate, symbols = 100000, 1000
	tf := startFeed(t, func(c *Config) { c.Symbols, c.Rate = symbols, rate })
	stuckClient(t, tf, allSymbols(tf.Feed))
	waitFor(t, 5*time.Second, "the stuck client's queue never filled", func() bool {
		for _, c := range tf.reg.snapshot() {
			c.mu.Lock()
			n := len(c.out)
			c.mu.Unlock()
			if n >= queueLimit {
				return true
			}
		}
		return false
	})
	h := dial(t, tf.url)
	h.subscribe("SIM/0001")
	start, n := time.Now(), 0
	for time.Since(start) < time.Second {
		h.mustRead()
		n++
	}
	if share := rate / symbols; n < share/2 || n > 2*share || tf.stats.behind.Load() == 0 {
		t.Fatalf("SIM/0001 sent %d ticks in a second, behind %d; its share is %d, and the stuck client's are owed",
			n, tf.stats.behind.Load(), share)
	}
}

// The end of a run does not wait for a client that stopped reading: before,
// it waited for the pump, which waited on the stuck socket until its 10 s
// write timeout. Nothing of the feed outlives Serve.
func TestShutdownIsNotHeldByAStuckClient(t *testing.T) {
	before := runtime.NumGoroutine()
	tf := startFeed(t, func(c *Config) { c.Symbols, c.Rate, c.Firehose = 1000, 100000, true })
	stuck := stuckClient(t, tf, "")
	h := dial(t, tf.url)
	ended := make(chan error, 1)
	go func() {
		_, err := h.read()
		for ; err == nil; _, err = h.read() {
		}
		ended <- err
	}()
	waitFor(t, 5*time.Second, "the stuck client never missed a frame", func() bool { return tf.stats.skipped.Load() > 0 })
	begin := time.Now()
	tf.stop()
	if took := time.Since(begin); took > 1600*time.Millisecond { // lingerTime, the last writes' deadline
		t.Fatalf("Serve took %v to return beside a stuck client; want about a second", took)
	}
	if err := <-ended; !websocket.IsCloseError(err, websocket.CloseGoingAway) {
		t.Fatalf("the reading client ended with %v, want close 1001", err)
	}
	stuck.Close()
	h.c.Close()
	waitFor(t, 3*time.Second, "goroutines are left after Serve returned", func() bool { return runtime.NumGoroutine() <= before })
}

// A write that cannot finish within the write timeout drops the connection
// (10 s in a run; shortened here).
func TestStuckClientIsDroppedAtTheWriteTimeout(t *testing.T) {
	tf := startFeed(t, func(c *Config) { c.Symbols, c.Rate, c.Firehose = 1000, 100000, true },
		func(f *Feed) { f.writeTimeout = 300 * time.Millisecond })
	stuckClient(t, tf, "")
	waitFor(t, 5*time.Second, "a client that never reads is still connected", func() bool { return tf.stats.writeErrors.Load() == 1 })
	waitFor(t, 2*time.Second, "the dropped client still holds its slot", func() bool { conns, _ := tf.reg.usage(); return conns == 0 })
}

// A client that sends commands but reads none of the answers is dropped once
// its queue passes replyLimit, long before the write timeout: answers are
// queued by the read loop, not written by it, so they need a bound of their
// own.
func TestClientThatNeverReadsItsAnswersIsDropped(t *testing.T) {
	// The writer's write timeout would drop this client as well; a minute keeps
	// it out of the test, so only the reply limit can drop the client in time.
	tf := startFeed(t, func(c *Config) { c.Symbols, c.Rate = 1000, 1 },
		func(f *Feed) { f.writeTimeout = time.Minute })
	nc := stuckClient(t, tf, "")
	subscribe := frame(0x81, []byte(`{"action":"subscribe","params":{"symbols":"`+allSymbols(tf.Feed)+`"}}`), true)
	// Each answer is 56 KB. How many the kernel buffers before the limit trips
	// depends on the machine: Linux grows loopback buffers to megabytes, and
	// under -race on a slow CI runner the feed reads the requests late. A fixed
	// count of 200 failed there, so send until the feed drops the client, with
	// a bound far above any buffer, then wait for the drop.
	if err := nc.SetWriteDeadline(time.Now().Add(15 * time.Second)); err != nil {
		t.Fatal(err)
	}
	for n := 0; n < 2000 && tf.stats.writeErrors.Load() == 0; n++ {
		if _, err := nc.Write(subscribe); err != nil {
			break // dropped while sending, or the feed stopped reading
		}
		time.Sleep(time.Millisecond)
	}
	waitFor(t, 15*time.Second, "the reply limit did not drop the client", func() bool { return tf.stats.writeErrors.Load() == 1 })
}
