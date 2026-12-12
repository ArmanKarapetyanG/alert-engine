package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/mockfeed"
	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/profile"
)

var syntheticOnlyFlags = []string{"symbols", "prefix", "rate", "profile", "volatility", "ts-step", "late", "record"}

func feed(args []string, getenv func(string) string, stderr io.Writer) int {
	cfg, err := parseFeed(args, getenv, stderr)
	if errors.Is(err, flag.ErrHelp) {
		return exitOK
	}
	if err != nil {
		fmt.Fprintf(stderr, "loadgen feed: %v\n", err)
		return exitUsage
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err = mockfeed.Run(ctx, cfg); err != nil {
		fmt.Fprintf(stderr, "loadgen feed: %v\n", err)
		return exitFailure
	}

	return exitOK
}

func parseFeed(args []string, getenv func(string) string, out io.Writer) (mockfeed.Config, error) {
	cfg := mockfeed.Defaults()
	cfg.Log = out
	fs, profileText := feedFlags(&cfg, out)
	if err := fs.Parse(args); err != nil {
		return cfg, err
	}
	if fs.NArg() > 0 {
		return cfg, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	set := flagsSet(fs)
	if err := applyEnv(&cfg, getenv, set); err != nil {
		return cfg, err
	}
	p, err := profile.Parse(*profileText)
	if err != nil {
		return cfg, err
	}
	cfg.Profile = p
	if err = checkReplayFlags(set); err != nil {
		return cfg, err
	}

	return cfg, cfg.Validate()
}

func feedFlags(cfg *mockfeed.Config, out io.Writer) (fs *flag.FlagSet, profileText *string) {
	fs = flag.NewFlagSet("loadgen feed", flag.ContinueOnError)
	fs.SetOutput(out)
	fs.StringVar(&cfg.Listen, "listen", cfg.Listen, "address to listen on")
	fs.IntVar(&cfg.Symbols, "symbols", cfg.Symbols, "number of synthetic symbols")
	fs.StringVar(&cfg.Prefix, "prefix", cfg.Prefix, "symbol name prefix")
	fs.Float64Var(&cfg.Rate, "rate", cfg.Rate, "base ticks per second across all subscribed symbols (env RATE if the flag is absent)")
	profileText = fs.String("profile", "", `rate multiplier schedule, e.g. "30s@1x,10s@50x"; empty is constant`)
	fs.DurationVar(&cfg.Duration, "duration", 0, "run time; 0 runs until SIGINT/SIGTERM (env DURATION if the flag is absent)")
	fs.Int64Var(&cfg.Seed, "seed", cfg.Seed, "seed of the price walks and of --dup/--late")
	fs.Float64Var(&cfg.Volatility, "volatility", cfg.Volatility, "standard deviation of a step, relative to the price")
	fs.DurationVar(&cfg.TSStep, "ts-step", cfg.TSStep, "timestamp granularity; 60s imitates the live Basic stream")
	fs.Float64Var(&cfg.Dup, "dup", 0, "probability that a canonical tick is sent twice")
	fs.Float64Var(&cfg.Late, "late", 0, "probability of a late frame (earlier price, timestamp 1-3 steps back) after a tick")
	fs.DurationVar(&cfg.DropConn, "drop-conn", 0, "close every connection this often, without a close frame; 0 is off")
	fs.IntVar(&cfg.MaxConns, "max-conns", cfg.MaxConns, "connections beyond this get HTTP 503")
	fs.IntVar(&cfg.MaxMessage, "max-message", cfg.MaxMessage, "longest client message in bytes, longer ones get close 1009; the live feed takes up to 1048576")
	fs.StringVar(&cfg.SummaryPath, "summary", "", "write the JSON summary to this file at the end")
	fs.DurationVar(&cfg.Stall, "stall", 0, "go silent for this long every --stall-every, keeping connections open; 0 is off")
	fs.DurationVar(&cfg.StallEvery, "stall-every", cfg.StallEvery, "period of --stall")
	fs.BoolVar(&cfg.Firehose, "firehose", false, "subscribe every connection to all symbols when it connects")
	fs.StringVar(&cfg.APIKey, "apikey", "", "require this key, as ?apikey= or the X-TD-APIKEY header")
	fs.StringVar(&cfg.RecordPath, "record", "", "write a JSON line per canonical tick to this file")
	fs.StringVar(&cfg.ReplayPath, "replay", "", "replay the price frames of a recording instead of the synthetic walk")
	fs.Float64Var(&cfg.Speed, "speed", cfg.Speed, "replay speed: recorded gaps are divided by it")

	return fs, profileText
}

func flagsSet(fs *flag.FlagSet) map[string]bool {
	set := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { set[f.Name] = true })

	return set
}

// A replay keeps the pace of its recording, so RATE does not apply to it.
func applyEnv(cfg *mockfeed.Config, getenv func(string) string, set map[string]bool) error {
	if v := getenv("RATE"); v != "" && !set["rate"] && !set["replay"] {
		rate, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return fmt.Errorf("RATE=%q: %w", v, err)
		}
		cfg.Rate = rate
	}
	if v := getenv("DURATION"); v != "" && !set["duration"] {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("DURATION=%q: %w", v, err)
		}
		cfg.Duration = d
	}

	return nil
}

func checkReplayFlags(set map[string]bool) error {
	if !set["replay"] {
		return nil
	}
	for _, name := range syntheticOnlyFlags {
		if set[name] {
			return fmt.Errorf("--%s does not apply to --replay", name)
		}
	}

	return nil
}
