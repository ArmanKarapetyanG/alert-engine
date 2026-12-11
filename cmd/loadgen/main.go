// Command loadgen will hold the load tooling of SPEC §14: a mock feed that
// speaks the Twelve Data protocol, a rule seeder, an independent verifier and
// a run command that chains them. Until then it only proves the wiring:
// `task prod:flood` starts it from the production image.
package main

import (
	"fmt"
	"os"
)

const usage = `usage: loadgen <feed|rules|verify|run> [flags]

  feed    mock WebSocket feed in the Twelve Data protocol
  rules   seed rules through the bulk API
  verify  compare received alerts with an independent oracle
  run     seed, flood, verify and print one summary line`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
	switch os.Args[1] {
	case "feed", "rules", "verify", "run":
		fmt.Fprintf(os.Stderr, "loadgen %s: not implemented yet\n", os.Args[1])
		os.Exit(3)
	default:
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
}
