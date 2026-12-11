// Command loadgen holds the load tooling of SPEC §14: a mock feed that
// speaks the Twelve Data protocol, a rule seeder, an independent verifier and
// a run command that chains them. Only feed exists so far; the others exit 3.
package main

import (
	"fmt"
	"io"
	"os"
)

const usage = `usage: loadgen <feed|rules|verify|run> [flags]

  feed    mock WebSocket feed in the Twelve Data protocol
  rules   seed rules through the bulk API
  verify  compare received alerts with an independent oracle
  run     seed, flood, verify and print one summary line`

func main() {
	os.Exit(run(os.Args[1:], os.Getenv, os.Stderr))
}

// run returns the exit code: 0 done, 1 failed, 2 bad usage, 3 not written yet.
func run(args []string, getenv func(string) string, stderr io.Writer) int {
	if len(args) < 1 {
		fmt.Fprintln(stderr, usage)
		return 2
	}
	switch args[0] {
	case "feed":
		return feed(args[1:], getenv, stderr)
	case "rules", "verify", "run":
		fmt.Fprintf(stderr, "loadgen %s: not implemented yet\n", args[0])
		return 3
	default:
		fmt.Fprintln(stderr, usage)
		return 2
	}
}
