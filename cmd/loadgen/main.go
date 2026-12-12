// Command loadgen is the load tooling: a mock feed in the Twelve Data protocol.
package main

import (
	"fmt"
	"io"
	"os"
)

const usage = `usage: loadgen feed [flags]

  feed    mock WebSocket feed in the Twelve Data protocol`

func main() {
	os.Exit(run(os.Args[1:], os.Getenv, os.Stderr))
}

func run(args []string, getenv func(string) string, stderr io.Writer) int {
	if len(args) < 1 {
		_, _ = fmt.Fprintln(stderr, usage)
		return 2
	}

	switch args[0] {
	case "feed":
		return feed(args[1:], getenv, stderr)
	default:
		_, _ = fmt.Fprintln(stderr, usage)
		return 2
	}
}
