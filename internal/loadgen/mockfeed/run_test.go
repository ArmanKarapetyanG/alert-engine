package mockfeed

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// syncBuffer is a log the status goroutine and Run can share.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// The end of a run, by --duration or by the signal context: Run stops the
// feed, writes the summary file and prints its line.
func TestRunWritesSummary(t *testing.T) {
	for _, byDuration := range []bool{true, false} {
		path := filepath.Join(t.TempDir(), "feed-summary.json")
		var log syncBuffer
		cfg := Defaults()
		cfg.Listen, cfg.SummaryPath, cfg.Log = "127.0.0.1:0", path, &log
		cfg.StatusEvery, cfg.Profile = 100*time.Millisecond, mustProfile(t, "1s@2x")
		ctx := context.Background()
		if byDuration {
			cfg.Duration = 300 * time.Millisecond
		} else {
			var cancel context.CancelFunc
			ctx, cancel = context.WithCancel(ctx)
			time.AfterFunc(300*time.Millisecond, cancel) // what SIGINT does through signal.NotifyContext
		}
		if err := Run(ctx, cfg); err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var keys map[string]json.RawMessage
		if err = json.Unmarshal(data, &keys); err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{"seed", "symbols", "prefix", "volatility", "ts_step_s", "rate", "profile",
			"started_at", "ended_at", "sent", "dup", "late", "drops", "connections", "behind", "ignored_messages"} {
			if _, ok := keys[key]; !ok {
				t.Errorf("summary has no %q: %s", key, data[:min(len(data), 300)])
			}
		}
		var sum Summary
		if err = json.Unmarshal(data, &sum); err != nil {
			t.Fatal(err)
		}
		// Wall-clock times: the wall clock may be slewed against the timer's
		// monotonic clock, so allow a little less than the 300 ms run.
		took := sum.EndedAt.Sub(sum.StartedAt)
		if sum.Seed != 1 || sum.Symbols != 1000 || len(sum.Sent) != 1000 || sum.Prefix != "SIM/" ||
			sum.Rate != 5000 || sum.Profile != "1s@2x" || sum.TSStepS != 1 || took < 250*time.Millisecond || took > 5*time.Second {
			t.Errorf("summary %+v", sum)
		}
		out := log.String()
		for _, want := range []string{"feed: listening on 127.0.0.1:", "feed: target 10000/s actual", "feed: done in"} {
			if !strings.Contains(out, want) {
				t.Errorf("log lacks %q:\n%s", want, out)
			}
		}
	}
}

func TestRunRefusesBadConfig(t *testing.T) {
	cfg := Defaults()
	cfg.Symbols, cfg.Dup, cfg.TSStep = 0, 2, 1500*time.Millisecond
	err := Run(context.Background(), cfg)
	for _, want := range []string{"--symbols 0", "--dup 2", "--ts-step 1.5s"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("error %v, want it to mention %q", err, want)
		}
	}
}
