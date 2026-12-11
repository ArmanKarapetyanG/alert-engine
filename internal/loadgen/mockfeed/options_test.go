package mockfeed

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestFirehoseSubscribesEverything(t *testing.T) {
	tf := startFeed(t, func(c *Config) { c.Symbols, c.Firehose = 5, true })
	c := dial(t, tf.url)
	seen := map[string]int{}
	for _, ev := range c.prices(50) {
		seen[ev.Symbol]++
	}
	if len(seen) != 5 {
		t.Fatalf("firehose delivered %v, want all 5 symbols", seen)
	}
	c.send(`{"action":"unsubscribe","params":{"symbols":"SIM/0001"}}`)
	c.sync()
	time.Sleep(50 * time.Millisecond)
	for _, ev := range c.sync() {
		if ev.Symbol == "SIM/0001" {
			t.Fatal("unsubscribe does not work on a firehose connection")
		}
	}
}

func TestAPIKey(t *testing.T) {
	tf := startFeed(t, func(c *Config) { c.APIKey = "s3cret" })
	refused := func(name, url string, header http.Header) {
		t.Helper()
		_, resp, err := dialer().Dial(url, header)
		if !errors.Is(err, websocket.ErrBadHandshake) || resp == nil {
			t.Fatalf("%s: %v, want a refused handshake", name, err)
		}
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK || string(body) != authError {
			t.Fatalf("%s: %d %s, want 200 %s", name, resp.StatusCode, body, authError)
		}
	}
	refused("no key", tf.url, nil)
	refused("wrong key", tf.url+"?apikey=guess", nil)
	refused("wrong header", tf.url, http.Header{"X-Td-Apikey": {"guess"}})

	c := dial(t, tf.url+"?apikey=s3cret")
	c.subscribe("SIM/0001")
	conn, _, err := dialer().Dial(tf.url, http.Header{"X-Td-Apikey": {"s3cret"}})
	if err != nil {
		t.Fatalf("key in the header: %v", err)
	}
	conn.Close()
	resp, err := plainHTTP.Get(tf.http + "/status") // diagnostics stay open
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("/status with --apikey: %v %v", resp, err)
	}
	resp.Body.Close()
}

func TestStatusEndpoint(t *testing.T) {
	tf := startFeed(t, func(c *Config) { c.Rate, c.Dup = 2000, 0.5 })
	c := dial(t, tf.url)
	c.subscribe("SIM/0001,SIM/0002,NOPE")
	c.prices(100)
	c.send(`gibberish`)
	c.sync()
	resp, err := plainHTTP.Get(tf.http + "/status")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var st Status
	if err = json.NewDecoder(resp.Body).Decode(&st); err != nil {
		t.Fatal(err)
	}
	if resp.Header.Get("Content-Type") != "application/json" || st.Mode != "synthetic" || st.TargetRate != 2000 ||
		math.Abs(st.TargetRateMean-2000) > 1e-6 || st.Sent < 60 || st.Dup == 0 || st.Connections != 1 ||
		st.ActiveConnections != 1 || st.SubscribedSymbols != 2 || st.IgnoredMessages != 1 || st.Stalled ||
		st.UptimeS <= 0 || st.ActualRate <= 0 {
		t.Fatalf("status %+v", st)
	}
}

// With a profile, a status line's target is the mean over its interval, as
// its actual rate is: the rate at the instant of printing belongs to
// whichever phase the line lands in, and made a feed on target look off by
// up to the profile's swing. Here every 200 ms interval spans one period of
// 1x and 3x, so every mean is 2x.
func TestStatusTargetIsTheIntervalMean(t *testing.T) {
	var log syncBuffer
	tf := startFeed(t, func(c *Config) {
		c.Rate, c.Log, c.StatusEvery = 1000, &log, 200*time.Millisecond
		c.Profile = mustProfile(t, "100ms@1x,100ms@3x")
	})
	waitFor(t, 3*time.Second, "fewer than 4 status lines", func() bool { return strings.Count(log.String(), "feed: target") >= 4 })
	for _, line := range strings.Split(log.String(), "\n") {
		var target float64
		if _, err := fmt.Sscanf(line, "feed: target %f/s", &target); err == nil && math.Abs(target-2000) > 100 {
			t.Errorf("%s\nwant a target of 2000/s, the mean of the interval", line)
		}
	}
	resp, err := plainHTTP.Get(tf.http + "/status")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var st Status
	if err = json.NewDecoder(resp.Body).Decode(&st); err != nil {
		t.Fatal(err)
	}
	if math.Abs(st.TargetRateMean-2000) > 100 || (st.TargetRate != 1000 && st.TargetRate != 3000) {
		t.Fatalf("/status target_rate_mean %v, target_rate %v; want 2000 and 1000 or 3000", st.TargetRateMean, st.TargetRate)
	}
}
