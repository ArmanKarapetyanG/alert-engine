package mockfeed

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"slices"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/ws"
)

const (
	maxReplayFrames      = 10_000_000
	maxReplayLineLen     = 1 << 20
	replayScanBufferSize = 64 << 10
	// maxReplayPayloadLen is a bound that replyLimit counts on.
	maxReplayPayloadLen = 1 << 16
)

// recording is the price frames of a file written by scripts/record-feed.sh ({"t_ms", "raw"} per line).
type recording struct {
	names   []string                   // sorted; len ≤ MaxSymbols
	entries map[string]json.RawMessage // subscribe-status success entries by symbol; len ≤ MaxSymbols
	frames  []replayFrame              // len ≤ maxReplayFrames
	data    []byte                     // every frame, WebSocket header included
	cycle   time.Duration              // one pass, including a mean gap before the loop
}

type replayFrame struct {
	at         time.Duration // since the first price frame
	symbol     int32         // index in recording.names
	start, end int           // the frame is recording.data[start:end]
}

type recordedFrames struct {
	prices  []recordedPrice            // in file order; len ≤ maxReplayFrames
	entries map[string]json.RawMessage // by symbol; len ≤ MaxSymbols
}

type recordedPrice struct {
	tMs    int64
	symbol string
	raw    string
}

type recordedEvent struct {
	Event   string            `json:"event"`
	Symbol  string            `json:"symbol"`
	Success []json.RawMessage `json:"success"`
}

func loadRecording(path string) (*recording, error) {
	recorded, err := readRecording(path)
	if err != nil {
		return nil, err
	}
	if len(recorded.prices) == 0 {
		return nil, fmt.Errorf("%s: no price frames", path)
	}
	names := recorded.symbols()
	if len(names) > MaxSymbols {
		return nil, fmt.Errorf("%s: %d symbols, more than %d", path, len(names), MaxSymbols)
	}
	rec := &recording{names: names, entries: recorded.entries}
	rec.schedule(recorded.prices)

	return rec, nil
}

func readRecording(path string) (*recordedFrames, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	recorded := &recordedFrames{entries: map[string]json.RawMessage{}}
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, replayScanBufferSize), maxReplayLineLen)
	for n := 1; scanner.Scan(); n++ {
		if err := recorded.addLine(scanner.Bytes()); err != nil {
			return nil, fmt.Errorf("%s:%d: %w", path, n, err)
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}

	return recorded, nil
}

// addLine skips a blank line and a message that is not an event: they have nothing to replay.
func (rf *recordedFrames) addLine(text []byte) error {
	if len(bytes.TrimSpace(text)) == 0 {
		return nil
	}
	var line struct {
		TMs int64  `json:"t_ms"`
		Raw string `json:"raw"`
	}
	if err := json.Unmarshal(text, &line); err != nil {
		return err
	}
	ev, ok := decodeEvent(line.Raw)
	if !ok {
		return nil
	}
	switch {
	case ev.Event == "price" && ev.Symbol != "":
		return rf.addPrice(recordedPrice{tMs: line.TMs, symbol: ev.Symbol, raw: line.Raw})
	case ev.Event == "subscribe-status":
		return rf.addEntries(ev.Success)
	}

	return nil
}

func decodeEvent(raw string) (recordedEvent, bool) {
	var ev recordedEvent
	err := json.Unmarshal([]byte(raw), &ev)

	return ev, err == nil
}

func (rf *recordedFrames) addPrice(price recordedPrice) error {
	if len(price.raw) >= maxReplayPayloadLen || len(rf.prices) == maxReplayFrames {
		return fmt.Errorf("frame over 64 KiB or more than %d frames", maxReplayFrames)
	}
	rf.prices = append(rf.prices, price)

	return nil
}

func (rf *recordedFrames) addEntries(success []json.RawMessage) error {
	for _, entry := range success {
		var s struct {
			Symbol string `json:"symbol"`
		}
		if json.Unmarshal(entry, &s) != nil || s.Symbol == "" {
			continue
		}
		if _, seen := rf.entries[s.Symbol]; !seen && len(rf.entries) == MaxSymbols {
			return fmt.Errorf("more than %d subscribed symbols", MaxSymbols)
		}
		rf.entries[s.Symbol] = entry
	}

	return nil
}

// symbols includes those the recorded subscription accepted but that never ticked (AAPL outside US hours).
func (rf *recordedFrames) symbols() []string {
	seen := make(map[string]struct{}, len(rf.entries))
	for _, price := range rf.prices {
		seen[price.symbol] = struct{}{}
	}
	for name := range rf.entries {
		seen[name] = struct{}{}
	}

	return slices.Sorted(maps.Keys(seen))
}

func (r *recording) schedule(prices []recordedPrice) {
	index := make(map[string]int32, len(r.names))
	for i, name := range r.names {
		index[name] = int32(i)
	}
	first, at := prices[0].tMs, time.Duration(0)
	for _, price := range prices {
		// Arrival times never go back, so the schedule is monotonic.
		at = max(at, time.Duration(price.tMs-first)*time.Millisecond)
		start := len(r.data)
		r.data = ws.AppendFrame(r.data, ws.OpText, []byte(price.raw))
		r.frames = append(r.frames, replayFrame{at: at, symbol: index[price.symbol], start: start, end: len(r.data)})
	}
	r.cycle = cycleLength(at, len(r.frames))
}

// cycleLength is the span plus a mean gap before the loop starts again; a lone frame loops every second.
func cycleLength(span time.Duration, n int) time.Duration {
	if n <= 1 {
		return time.Second
	}

	return max(span+span/time.Duration(n-1), time.Millisecond)
}
