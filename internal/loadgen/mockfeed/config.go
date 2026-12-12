// Package mockfeed implements `loadgen feed`: a WebSocket server that speaks
// the Twelve Data price-stream protocol and floods its subscribers with
// deterministic synthetic prices or with a replayed recording (SPEC §14.1).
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
	// MaxSymbols bounds the synthetic universe: each symbol costs about 250 bytes.
	MaxSymbols = 1_000_000
	// MaxConnsLimit bounds --max-conns.
	MaxConnsLimit = 1024
	// MaxRate bounds --rate; the profile can still multiply it.
	MaxRate = 10_000_000
	// maxPrefixLen bounds --prefix so a frame always fits a 4-byte header.
	maxPrefixLen = 32
	// MaxMessageLimit bounds --max-message: the live feed takes messages up to 1 MB (SPEC §5.1).
	MaxMessageLimit = 1 << 20
	minMessageLimit = 1 << 10
)

// Config describes one feed run.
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
	MaxMessage  int // bytes
	SummaryPath string
	Stall       time.Duration // 0: off
	StallEvery  time.Duration
	Firehose    bool
	APIKey      string // empty: no authentication
	RecordPath  string
	ReplayPath  string
	Speed       float64
	StatusEvery time.Duration // 0: no periodic status line
	Log         io.Writer     // nil: discarded
}

// Defaults returns the documented defaults of `loadgen feed`.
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
		MaxMessage:  ws.DefaultMaxMessage,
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
		check(validPrefix(c.Prefix), "--prefix %q: at most %d printable ASCII characters, no quotes, backslashes, commas or spaces", c.Prefix, maxPrefixLen)
	}
	check(c.Rate > 0 && c.Rate <= MaxRate, "--rate %v: want above 0, at most %d", c.Rate, MaxRate)
	check(c.Duration >= 0, "--duration %v is negative", c.Duration)
	check(c.Volatility >= 0 && c.Volatility <= 1, "--volatility %v: want 0 to 1", c.Volatility)
	check(c.TSStep >= time.Second && c.TSStep%time.Second == 0, "--ts-step %v: want a positive whole number of seconds", c.TSStep)
	check(c.Dup >= 0 && c.Dup <= 1, "--dup %v: want a probability, 0 to 1", c.Dup)
	check(c.Late >= 0 && c.Late <= 1, "--late %v: want a probability, 0 to 1", c.Late)
	check(c.DropConn >= 0, "--drop-conn %v is negative", c.DropConn)
	check(c.MaxConns >= 1 && c.MaxConns <= MaxConnsLimit, "--max-conns %d: want 1 to %d", c.MaxConns, MaxConnsLimit)
	check(c.MaxMessage >= minMessageLimit && c.MaxMessage <= MaxMessageLimit, "--max-message %d: want %d to %d bytes", c.MaxMessage, minMessageLimit, MaxMessageLimit)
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

// validPrefix keeps symbol names safe in JSON and in the comma-separated subscribe form.
func validPrefix(p string) bool {
	if len(p) > maxPrefixLen {
		return false
	}
	for _, c := range []byte(p) {
		if c <= ' ' || c > '~' || c == '"' || c == '\\' || c == ',' {
			return false
		}
	}

	return true
}
