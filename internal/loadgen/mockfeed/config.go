// Package mockfeed is `loadgen feed`: a WebSocket server that speaks the
// Twelve Data price-stream protocol and floods its subscribers with
// deterministic synthetic prices or with a replayed recording (SPEC §14.1).
// It is the feed for local development of the adapter and the flood source
// for load tests, so it must never be the bottleneck: one pump goroutine
// batches every connection's frames into one socket write per wake-up.
package mockfeed

import (
	"errors"
	"fmt"
	"io"
	"math"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/profile"
	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/ws"
)

const (
	// MaxSymbols bounds the synthetic universe; each symbol costs about 250
	// bytes (walk, frame prefix, subscription bits), so the cap is ~250 MB.
	MaxSymbols = 1_000_000
	// MaxConnsLimit bounds --max-conns: subscription bits are stored per
	// symbol, one word per 64 connections.
	MaxConnsLimit = 1024
	// MaxRate bounds --rate; the profile can still multiply it.
	MaxRate = 10_000_000
	// maxPrefix bounds --prefix so a frame always fits a 4-byte header.
	maxPrefix = 32
	// MaxMessageLimit bounds --max-message: the live feed takes incoming
	// messages up to 1 MB (SPEC §5.1). Each read loop may hold one message.
	MaxMessageLimit = 1 << 20
)

// Config is one feed run. Defaults gives the values of the command's flags.
type Config struct {
	Listen      string
	Symbols     int
	Prefix      string
	Rate        float64 // base ticks per second across all subscribed symbols
	Profile     profile.Profile
	Duration    time.Duration // 0: until the context ends
	Seed        int64
	Volatility  float64
	TSStep      time.Duration // whole seconds
	Dup, Late   float64       // probabilities per canonical tick
	DropConn    time.Duration // 0: off
	MaxConns    int
	MaxMessage  int // bytes of a client message; longer ones get close 1009
	SummaryPath string
	Stall       time.Duration // 0: off
	StallEvery  time.Duration
	Firehose    bool
	APIKey      string // empty: no authentication
	RecordPath  string
	ReplayPath  string
	Speed       float64
	StatusEvery time.Duration // 0: no periodic status line
	Log         io.Writer     // status and summary lines; nil discards them
}

// Defaults are the documented defaults of `loadgen feed`.
func Defaults() Config {
	return Config{
		Listen:      ":9900",
		Symbols:     1000,
		Prefix:      "SIM/",
		Rate:        5000,
		Seed:        1,
		Volatility:  0.0005,
		TSStep:      time.Second,
		MaxConns:    64,
		MaxMessage:  ws.MaxMessage,
		StallEvery:  time.Minute,
		Speed:       1,
		StatusEvery: 5 * time.Second,
	}
}

// Validate reports every invalid setting at once.
func (c Config) Validate() error {
	var errs []error
	check := func(ok bool, format string, args ...any) {
		if !ok {
			errs = append(errs, fmt.Errorf(format, args...))
		}
	}
	replay := c.ReplayPath != ""
	if !replay {
		check(c.Symbols >= 1 && c.Symbols <= MaxSymbols, "--symbols %d: want 1 to %d", c.Symbols, MaxSymbols)
		check(validPrefix(c.Prefix), "--prefix %q: at most %d printable ASCII characters, no quotes, backslashes, commas or spaces", c.Prefix, maxPrefix)
	}
	check(c.Rate > 0 && c.Rate <= MaxRate, "--rate %v: want above 0, at most %d", c.Rate, MaxRate)
	check(c.Duration >= 0, "--duration %v is negative", c.Duration)
	check(c.Volatility >= 0 && c.Volatility <= 1, "--volatility %v: want 0 to 1", c.Volatility)
	check(c.TSStep >= time.Second && c.TSStep%time.Second == 0, "--ts-step %v: want a positive whole number of seconds", c.TSStep)
	check(c.Dup >= 0 && c.Dup <= 1, "--dup %v: want a probability, 0 to 1", c.Dup)
	check(c.Late >= 0 && c.Late <= 1, "--late %v: want a probability, 0 to 1", c.Late)
	check(c.DropConn >= 0, "--drop-conn %v is negative", c.DropConn)
	check(c.MaxConns >= 1 && c.MaxConns <= MaxConnsLimit, "--max-conns %d: want 1 to %d", c.MaxConns, MaxConnsLimit)
	check(c.MaxMessage >= 1<<10 && c.MaxMessage <= MaxMessageLimit, "--max-message %d: want 1024 to %d bytes", c.MaxMessage, MaxMessageLimit)
	check(c.Stall >= 0, "--stall %v is negative", c.Stall)
	check(c.Stall == 0 || c.StallEvery > c.Stall, "--stall-every %v must be longer than --stall %v", c.StallEvery, c.Stall)
	check(c.Speed > 0 && !math.IsInf(c.Speed, 0), "--speed %v: want a positive number", c.Speed)
	check(c.StatusEvery >= 0, "status interval %v is negative", c.StatusEvery)
	if replay {
		check(c.Late == 0, "--late needs canonical prices to repeat; --replay has none")
		check(c.RecordPath == "", "--record writes canonical ticks; --replay has none")
	}

	return errors.Join(errs...)
}

// validPrefix keeps symbol names safe to paste into JSON and into the
// comma-separated subscribe form without escaping.
func validPrefix(p string) bool {
	if len(p) > maxPrefix {
		return false
	}
	for _, c := range []byte(p) {
		if c <= ' ' || c > '~' || c == '"' || c == '\\' || c == ',' {
			return false
		}
	}

	return true
}
