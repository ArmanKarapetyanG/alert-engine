// Command alertd is the alert engine: the rules API, the tick path, the market
// feed and the UI in one process.
package main

import (
	"os"

	"github.com/ArmanKarapetyanG/alert-engine/internal/command"
)

func main() {
	os.Exit(command.Execute())
}
