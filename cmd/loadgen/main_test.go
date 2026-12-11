package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/mockfeed"
)

func env(vars map[string]string) func(string) string {
	return func(k string) string { return vars[k] }
}

// unservable gives a feed command an address that cannot be listened on, so
// a command that wrongly passes its checks fails at once with exit 1 instead
// of serving on :9900 until the test times out.
func unservable(args []string) []string {
	if len(args) == 0 || args[0] != "feed" {
		return args
	}

	return append([]string{"feed", "--listen", "127.0.0.1:99999"}, args[1:]...)
}

func TestExitCodes(t *testing.T) {
	tests := []struct {
		args []string
		want int
	}{
		{nil, 2},
		{[]string{"bogus"}, 2},
		{[]string{"rules"}, 3},
		{[]string{"verify", "--api", "x"}, 3},
		{[]string{"run"}, 3},
		{[]string{"feed", "--bogus"}, 2},
		{[]string{"feed", "--profile", "30s@fast"}, 2},
		{[]string{"feed", "--symbols", "0"}, 2},
		{[]string{"feed", "--stall", "10s", "--stall-every", "5s"}, 2},
		{[]string{"feed", "extra"}, 2},
		{[]string{"feed", "--replay", "x.jsonl", "--rate", "5"}, 2},
		{[]string{"feed", "-h"}, 0},
		{[]string{"feed", "--duration", "nope"}, 2},
		{[]string{"feed", "--max-message", "1048577"}, 2},
		{[]string{"feed"}, 1}, // the address of unservable
	}
	for _, tt := range tests {
		var stderr bytes.Buffer
		if got := run(unservable(tt.args), env(nil), &stderr); got != tt.want {
			t.Errorf("loadgen %v = %d, want %d; stderr %s", tt.args, got, tt.want, stderr.String())
		}
	}
	if got := run(unservable([]string{"feed"}), env(map[string]string{"DURATION": "20"}), new(bytes.Buffer)); got != 2 {
		t.Errorf("DURATION without a unit: exit %d, want 2", got)
	}
}

func TestParseFeed(t *testing.T) {
	tests := []struct {
		name  string
		args  []string
		env   map[string]string
		check func(c mockfeed.Config) bool
	}{
		{"defaults", nil, nil, func(c mockfeed.Config) bool {
			d := mockfeed.Defaults()
			return c.Listen == ":9900" && c.Symbols == 1000 && c.Prefix == "SIM/" && c.Rate == 5000 &&
				c.Duration == 0 && c.Seed == 1 && c.Volatility == 0.0005 && c.TSStep == time.Second &&
				c.MaxConns == 64 && c.MaxMessage == 65536 && c.StatusEvery == d.StatusEvery && c.Profile.String() == ""
		}},
		{"env when flags are absent", nil, map[string]string{"RATE": "50000", "DURATION": "30s"}, func(c mockfeed.Config) bool {
			return c.Rate == 50000 && c.Duration == 30*time.Second
		}},
		{"flags win over env", []string{"--rate", "7", "--duration", "1m"}, map[string]string{"RATE": "50000", "DURATION": "30s"},
			func(c mockfeed.Config) bool { return c.Rate == 7 && c.Duration == time.Minute }},
		{"all flags", []string{"--listen", "127.0.0.1:1", "--symbols", "20000", "--prefix", "SIM42/", "--profile", "30s@1x,10s@50x",
			"--seed", "42", "--volatility", "0.01", "--ts-step", "60s", "--dup", "0.01", "--late", "0.005", "--drop-conn", "45s",
			"--max-conns", "8", "--summary", "s.json", "--stall", "2s", "--stall-every", "20s", "--firehose", "--apikey", "k",
			"--record", "r.jsonl", "--max-message", "1048576"}, nil,
			func(c mockfeed.Config) bool {
				return c.Listen == "127.0.0.1:1" && c.Symbols == 20000 && c.Prefix == "SIM42/" && c.Profile.Max() == 50 &&
					c.Seed == 42 && c.Volatility == 0.01 && c.TSStep == time.Minute && c.Dup == 0.01 && c.Late == 0.005 &&
					c.DropConn == 45*time.Second && c.MaxConns == 8 && c.SummaryPath == "s.json" && c.Stall == 2*time.Second &&
					c.StallEvery == 20*time.Second && c.Firehose && c.APIKey == "k" && c.RecordPath == "r.jsonl" &&
					c.MaxMessage == 1<<20
			}},
		{"replay ignores RATE", []string{"--replay", "x.jsonl", "--speed", "20"}, map[string]string{"RATE": "abc"},
			func(c mockfeed.Config) bool { return c.ReplayPath == "x.jsonl" && c.Speed == 20 }},
	}
	for _, tt := range tests {
		cfg, err := parseFeed(tt.args, env(tt.env), new(bytes.Buffer))
		if err != nil {
			t.Errorf("%s: %v", tt.name, err)
			continue
		}
		if !tt.check(cfg) {
			t.Errorf("%s: config %+v", tt.name, cfg)
		}
	}
	for _, bad := range []map[string]string{{"RATE": "fast"}, {"RATE": "0"}, {"DURATION": "-1s"}} {
		if _, err := parseFeed(nil, env(bad), new(bytes.Buffer)); err == nil {
			t.Errorf("env %v accepted", bad)
		}
	}
}

func TestFeedCommandRunsAndWritesSummary(t *testing.T) {
	path := filepath.Join(t.TempDir(), "summary.json")
	var stderr bytes.Buffer
	args := []string{"feed", "--listen", "127.0.0.1:0", "--duration", "200ms", "--symbols", "3", "--summary", path}
	if code := run(args, env(nil), &stderr); code != 0 {
		t.Fatalf("exit %d: %s", code, stderr.String())
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var sum struct {
		Symbols int     `json:"symbols"`
		Sent    []int64 `json:"sent"`
	}
	if err = json.Unmarshal(data, &sum); err != nil || sum.Symbols != 3 || len(sum.Sent) != 3 {
		t.Fatalf("summary %s (%v)", data, err)
	}
	if !strings.Contains(stderr.String(), "feed: done in") {
		t.Fatalf("no summary line in %s", stderr.String())
	}
}
