//go:build race

package mockfeed

// raceEnabled skips throughput measurements: the race detector slows both
// the feed and the client several times over.
const raceEnabled = true
