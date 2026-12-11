package mockfeed

import (
	"bufio"
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/series"
)

func TestRecordWritesEveryCanonicalTick(t *testing.T) {
	path := filepath.Join(t.TempDir(), "feed.jsonl")
	tf := startFeed(t, func(c *Config) { c.Seed, c.Symbols, c.Rate, c.Dup, c.RecordPath = 5, 3, 1000, 0.5, path })
	c := dial(t, tf.url)
	c.subscribe(symbolList(tf.Feed, 0, 1, 2))
	begin := time.Now().UnixNano()
	c.prices(150)
	summary := make(chan Summary, 1)
	go func() { summary <- tf.stop() }()
	for _, err := c.read(); err == nil; _, err = c.read() {
	}
	sum := <-summary
	end := time.Now().UnixNano()

	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	perSymbol := map[string]int{}
	lines := bufio.NewScanner(file)
	var lastNs int64
	for lines.Scan() {
		var r struct {
			Symbol string      `json:"symbol"`
			TS     int64       `json:"ts"`
			Price  json.Number `json:"price"`
			SendNs int64       `json:"send_ns"`
		}
		d := json.NewDecoder(bytes.NewReader(lines.Bytes()))
		d.DisallowUnknownFields()
		if err = d.Decode(&r); err != nil {
			t.Fatalf("line %q: %v", lines.Text(), err)
		}
		i, ok := tf.uni.lookup(r.Symbol)
		k := perSymbol[r.Symbol]
		if !ok || r.Price.String() != series.First(5, i, tf.cfg.Volatility, int64(k+1))[k].Text {
			t.Fatalf("line %q is not tick %d of %s", lines.Text(), k, r.Symbol)
		}
		if r.SendNs < max(begin-int64(time.Second), lastNs) || r.SendNs > end || r.TS != r.SendNs/1e9 && r.TS != r.SendNs/1e9-1 {
			t.Fatalf("line %q: send_ns or ts out of place", lines.Text())
		}
		lastNs = r.SendNs
		perSymbol[r.Symbol]++
	}
	for i, n := range sum.Sent {
		if perSymbol[tf.uni.names[i]] != int(n) {
			t.Fatalf("recorded %v, summary sent %v: dups must not be recorded", perSymbol, sum.Sent)
		}
	}
}

func TestRecordWarnsAboveTwentyThousand(t *testing.T) {
	var log syncBuffer
	cfg := Defaults()
	cfg.Rate, cfg.Profile, cfg.Log = 5000, mustProfile(t, "1s@1x,1s@5x"), &log
	cfg.RecordPath = filepath.Join(t.TempDir(), "r.jsonl")
	f, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	_ = f.rec.close()
	if !strings.Contains(log.String(), "warning: --record at a peak of 25000 ticks/s") {
		t.Fatalf("no warning: %q", log.String())
	}
}

// writeRecording writes lines in the format of scripts/record-feed.sh.
func writeRecording(t *testing.T, frames map[int64]string) string {
	t.Helper()
	var b strings.Builder
	for _, at := range []int64{1000, 1100, 1150, 1200, 1300, 1500} {
		if raw, ok := frames[at]; ok {
			line, _ := json.Marshal(map[string]any{"t_ms": at, "raw": raw})
			b.Write(line)
			b.WriteByte('\n')
		}
	}
	path := filepath.Join(t.TempDir(), "rec.jsonl")
	if err := os.WriteFile(path, []byte(b.String()), 0o600); err != nil {
		t.Fatal(err)
	}

	return path
}

func btc(price string) string {
	return `{"event":"price","symbol":"BTC/USD","currency_base":"Bitcoin","currency_quote":"US Dollar","exchange":"Binance","type":"Digital Currency","timestamp":1796982420,"price":` + price + `}`
}

func TestReplayLoopsRecordedFrames(t *testing.T) {
	path := writeRecording(t, map[int64]string{
		1000: `{"event":"subscribe-status","status":"ok","success":[{"symbol":"BTC/USD","exchange":"Binance","type":"DIGITAL_CURRENCY"}],"fails":null}`,
		1100: btc("46721.25"),
		1150: `{"event":"price","symbol":"EUR/USD","currency_base":"Euro","currency_quote":"US Dollar","type":"Physical Currency","timestamp":1796982420,"price":1.08328}`,
		1200: `{"event":"heartbeat","status":"ok"}`,
		1300: btc("46721.14"),
		1500: btc("46715.36"),
	})
	tf := startFeed(t, func(c *Config) { c.ReplayPath, c.Speed, c.Dup = path, 10, 0 })
	c := dial(t, tf.url)
	ev := c.subscribe("BTC/USD,XAU/USD")
	want := `{"event":"subscribe-status","status":"warning","success":[{"symbol":"BTC/USD","exchange":"Binance","type":"DIGITAL_CURRENCY"}],"fails":[{"symbol":"XAU/USD"}]}`
	if ev.raw != want {
		t.Fatalf("subscribe-status %s\nwant %s", ev.raw, want)
	}
	// The replay runs from the feed's start: the client joins the loop
	// wherever it is, so the first frame fixes the phase.
	cycle := []string{btc("46721.25"), btc("46721.14"), btc("46715.36")}
	phase := slices.Index(cycle, string(c.mustRead()))
	if phase < 0 {
		t.Fatal("the first frame is not a recorded BTC/USD frame")
	}
	var at []time.Time // at[m] is the arrival of cycle frame (phase+1+m) % 3
	for n := phase + 1; n < phase+10; n++ {
		msg := c.mustRead()
		at = append(at, time.Now())
		if string(msg) != cycle[n%3] {
			t.Fatalf("frame %d: %s, want %s", n, msg, cycle[n%3])
		}
	}
	// Recorded gaps 200 ms and 200 ms, a loop of 533 ms; at speed 10 the
	// gaps are 20 ms and the loop 53 ms.
	m := (3 - (phase+1)%3) % 3 // a loop start
	if gap := at[m+1].Sub(at[m]); gap < 10*time.Millisecond || gap > 60*time.Millisecond {
		t.Fatalf("gap %v between replayed frames, want about 20 ms", gap)
	}
	if loop := at[m+3].Sub(at[m]); loop < 40*time.Millisecond || loop > 120*time.Millisecond {
		t.Fatalf("loop took %v, want about 53 ms", loop)
	}
	if ev = c.subscribe("EUR/USD"); ev.Status != "ok" || !strings.Contains(ev.raw, `"exchange":"REPLAY"`) {
		t.Fatalf("EUR/USD has prices in the file but no recorded entry: %s", ev.raw)
	}
	sum := tf.stop()
	if sum.Symbols != 2 || sum.Sent[0] < 9 || sum.Replay != path || sum.Prefix != "" {
		t.Fatalf("summary %+v", sum)
	}
}

func TestLoadRecording(t *testing.T) {
	dir := t.TempDir()
	write := func(name string, lines ...string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	line := func(tMs int64, raw string) string {
		b, _ := json.Marshal(map[string]any{"t_ms": tMs, "raw": raw})
		return string(b)
	}
	for _, tt := range []struct{ name, path, err string }{
		{"missing", filepath.Join(dir, "none.jsonl"), "no such file"},
		{"broken line", write("a.jsonl", line(1, btc("1")), "{oops"), "a.jsonl:2:"},
		{"no prices", write("b.jsonl", line(1, `{"event":"heartbeat","status":"ok"}`)), "no price frames"},
		{"huge frame", write("c.jsonl", line(1, btc(strings.Repeat("9", 1<<16)))), "over 64 KiB"},
	} {
		if _, err := loadRecording(tt.path); err == nil || !strings.Contains(err.Error(), tt.err) {
			t.Errorf("%s: %v, want an error with %q", tt.name, err, tt.err)
		}
	}
	// A frame that is not JSON is skipped, arrival times that go back are
	// held, and a lone frame loops every second.
	rec, err := loadRecording(write("d.jsonl", line(5000, btc("1")), "", line(4000, "not json"), line(4000, btc("2"))))
	if err != nil || len(rec.frames) != 2 || rec.frames[1].at != 0 || rec.cycle != time.Millisecond {
		t.Fatalf("frames %+v cycle %v (%v)", rec.frames, rec.cycle, err)
	}
	if rec, err = loadRecording(write("e.jsonl", line(1, btc("1")))); err != nil || rec.cycle != time.Second {
		t.Fatalf("one frame: cycle %v (%v)", rec.cycle, err)
	}
}

// The Friday recording of the live feed (not in git; skipped without it).
func TestReplayRealRecording(t *testing.T) {
	path := filepath.Join("..", "..", "..", ".recordings", "td-fri-1800s.jsonl")
	if _, err := os.Stat(path); err != nil {
		t.Skip("no live recording in .recordings")
	}
	rec, err := loadRecording(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(rec.names, ",") != "AAPL,BTC/USD,EUR/USD,XAU/USD" || len(rec.frames) != 3433 || len(rec.entries) != 4 {
		t.Fatalf("universe %v, %d frames, %d entries; want 4 symbols, 3433 price frames, 4 recorded entries",
			rec.names, len(rec.frames), len(rec.entries))
	}
	var xau [][]byte // the first recorded XAU/USD payloads
	for _, fr := range rec.frames {
		if frame := rec.data[fr.off:fr.end]; rec.names[fr.sym] == "XAU/USD" && len(xau) < 5 {
			xau = append(xau, frame[headerLen(frame):])
		}
	}
	tf := startFeed(t, func(c *Config) { c.ReplayPath, c.Speed = path, 200 })
	c := dial(t, tf.url)
	// AAPL was accepted by the live feed and never ticked: subscribable, silent.
	want := `{"event":"subscribe-status","status":"ok","success":[{"symbol":"XAU/USD","exchange":"COMMODITY","type":"PRECIOUS_METAL"},{"symbol":"AAPL","exchange":"NASDAQ","type":"COMMON_STOCK"}],"fails":null}`
	if ev := c.subscribe("XAU/USD,AAPL"); ev.raw != want {
		t.Fatalf("subscribe-status %s\nwant %s", ev.raw, want)
	}
	for n, payload := range xau {
		if msg := c.mustRead(); !bytes.Equal(msg, payload) {
			t.Fatalf("frame %d: %s\nwant the recorded %s", n, msg, payload)
		}
	}
}

// headerLen is the length of a server frame header (2 or 4 bytes here).
func headerLen(frame []byte) int {
	if frame[1] == 126 {
		return 4
	}

	return 2
}
