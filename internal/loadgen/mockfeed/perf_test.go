package mockfeed

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// cpuTime is this process's user + system CPU time so far.
func cpuTime() time.Duration {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0
	}

	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

// TestThroughput is the check of PLAN §1.5: the feed alone must carry
// 300 000 messages per second, so that in a flood the engine, not the feed,
// is the bottleneck. A gorilla client reads every message over loopback for
// 10 s, then for 3 s at twice the rate: passing at the target alone would not
// tell a feed with headroom from one at its limit. The feed runs in a child
// process (this test binary, as TestFeedProcess), so its CPU is measured
// apart from the client's. LOADGEN_PERF_RATE overrides the target.
func TestThroughput(t *testing.T) {
	if testing.Short() {
		t.Skip("13 s load test; it runs without -short")
	}
	if raceEnabled {
		t.Skip("throughput is meaningless under the race detector")
	}
	rate := 300_000.0
	if v := os.Getenv("LOADGEN_PERF_RATE"); v != "" {
		var err error
		if rate, err = strconv.ParseFloat(v, 64); err != nil {
			t.Fatal(err)
		}
	}
	for _, phase := range []struct {
		rate float64
		d    time.Duration
	}{{rate, 10 * time.Second}, {2 * rate, 3 * time.Second}} {
		m := measure(t, phase.rate, phase.d)
		secs := m.elapsed.Seconds()
		got := float64(m.n) / secs
		t.Logf("target %.0f msg/s: received %d in %v = %.0f msg/s; behind %d; CPU: feed %.2f cores, client %.2f cores",
			phase.rate, m.n, m.elapsed.Round(time.Millisecond), got, m.behind, m.feedCPU.Seconds()/secs, m.clientCPU.Seconds()/secs)
		if got < 0.99*phase.rate {
			t.Errorf("%.0f msg/s, below 99%% of the %.0f target", got, phase.rate)
		}
	}
}

type measurement struct {
	n                  int
	elapsed            time.Duration
	feedCPU, clientCPU time.Duration
	behind             uint64
}

// measure starts a firehose feed process at rate and reads it for a second
// of warm-up, then for d.
func measure(t *testing.T, rate float64, d time.Duration) measurement {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestFeedProcess$")
	cmd.Env = append(os.Environ(), "LOADGEN_FEED_PROCESS="+strconv.FormatFloat(rate, 'f', -1, 64))
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		stdin.Close() // the feed process stops at EOF
		_ = cmd.Wait()
	}()
	var addr string
	for lines := bufio.NewScanner(stderr); addr == "" && lines.Scan(); {
		addr, _ = strings.CutPrefix(lines.Text(), "listening ")
	}
	if addr == "" {
		t.Fatal("the feed process did not start")
	}
	go func() { _, _ = io.Copy(io.Discard, stderr) }()
	answers := bufio.NewScanner(stdout)
	probe := func() (cpu time.Duration, behind uint64) {
		fmt.Fprintln(stdin)
		for answers.Scan() {
			if _, err := fmt.Sscanf(answers.Text(), "cpu %d behind %d", &cpu, &behind); err == nil {
				return cpu, behind
			}
		}
		t.Fatal("the feed process did not answer")
		return 0, 0
	}
	c, _, err := (&websocket.Dialer{}).Dial("ws://"+addr+"/", nil) // zero Dialer: no proxy
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	read := func(d time.Duration) int {
		n, until := 0, time.Now().Add(d)
		for {
			_, r, err := c.NextReader()
			if err != nil {
				t.Fatal(err)
			}
			if _, err = io.Copy(io.Discard, r); err != nil {
				t.Fatal(err)
			}
			if n++; n%1024 == 0 && time.Now().After(until) {
				return n
			}
		}
	}
	read(time.Second) // warm-up: buffers grow, the clocks settle
	feed0, behind0 := probe()
	client0, start := cpuTime(), time.Now()
	n := read(d)
	elapsed, client := time.Since(start), cpuTime()-client0
	feed1, behind1 := probe()

	return measurement{n: n, elapsed: elapsed, feedCPU: feed1 - feed0, clientCPU: client, behind: behind1 - behind0}
}

// TestFeedProcess is the feed of TestThroughput in a child process: 1000
// symbols, firehose. It prints "listening <addr>" on stderr, answers each
// line on stdin with "cpu <ns> behind <n>" on stdout, and stops at EOF.
func TestFeedProcess(t *testing.T) {
	v := os.Getenv("LOADGEN_FEED_PROCESS")
	if v == "" {
		t.Skip("the feed of TestThroughput, which starts it in a child process")
	}
	cfg := Defaults()
	var err error
	if cfg.Rate, err = strconv.ParseFloat(v, 64); err != nil {
		t.Fatal(err)
	}
	cfg.Symbols, cfg.Firehose, cfg.StatusEvery = 1000, true, 0
	f, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintf(os.Stderr, "listening %s\n", ln.Addr())
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan struct{})
	go func() {
		_, _ = f.Serve(ctx, ln)
		close(served)
	}()
	for in := bufio.NewScanner(os.Stdin); in.Scan(); {
		fmt.Printf("cpu %d behind %d\n", cpuTime(), f.stats.behind.Load())
	}
	cancel()
	<-served
}

// discardConn is a socket that accepts every write, for measuring the pump
// without the network.
type discardConn struct{ net.Conn }

func (discardConn) Write(p []byte) (int, error)      { return len(p), nil }
func (discardConn) SetWriteDeadline(time.Time) error { return nil }
func (discardConn) Close() error                     { return nil }

// BenchmarkTick is the pump's cost per canonical tick to one subscriber:
// walk step, frame build, queuing, and its share of a 256-tick write by the
// connection's writer. It must not allocate.
func BenchmarkTick(b *testing.B) {
	for _, bc := range []struct {
		name      string
		dup, late float64
	}{{"clean", 0, 0}, {"dirty", 0.01, 0.005}} {
		b.Run(bc.name, func(b *testing.B) {
			cfg := Defaults()
			cfg.Dup, cfg.Late = bc.dup, bc.late
			f, err := New(cfg)
			if err != nil {
				b.Fatal(err)
			}
			c := newConn(discardConn{}, nil)
			f.reg.reserve()
			f.reg.register(c, true)
			p := f.pump.(*synthPump)
			ts := time.Now().Unix()
			n := 0
			b.ReportAllocs()
			p.reg.mu.Lock()
			for b.Loop() {
				i := p.reg.next()
				if !p.tick(i, &p.syms[i], ts) {
					b.Fatal("the subscriber took no tick")
				}
				if n++; n%256 == 0 {
					p.release()
					p.reg.mu.Unlock()
					f.writeQueued(c) // the writer's turn, without its goroutine
					p.reg.mu.Lock()
				}
			}
			p.release()
			p.reg.mu.Unlock()
		})
	}
}
