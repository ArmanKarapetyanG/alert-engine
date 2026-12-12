// Command loadgen holds the load tooling of SPEC §14: a mock feed, a rule
// seeder, a verifier and a run command. Only feed is implemented.
package main

import (
	"fmt"
	"io"
	"os"
)

const (
	exitOK             = 0
	exitFailure        = 1
	exitUsage          = 2
	exitNotImplemented = 3
)

const usage = `usage: loadgen <feed|rules|verify|run> [flags]

  feed    mock WebSocket feed in the Twelve Data protocol
  rules   seed rules through the bulk API
  verify  compare received alerts with an independent oracle
  run     seed, flood, verify and print one summary line`

func main() {
	os.Exit(run(os.Args[1:], os.Getenv, os.Stderr))
}

func run(args []string, getenv func(string) string, stderr io.Writer) int {
	if len(args) < 1 {
		fmt.Fprintln(stderr, usage)
		return exitUsage
	}
	switch args[0] {
	case "feed":
		return feed(args[1:], getenv, stderr)
	case "rules", "verify", "run":
		fmt.Fprintf(stderr, "loadgen %s: not implemented yet\n", args[0])
		return exitNotImplemented
	default:
		fmt.Fprintln(stderr, usage)
		return exitUsage
	}
}
