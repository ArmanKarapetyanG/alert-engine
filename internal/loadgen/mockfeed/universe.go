package mockfeed

import (
	"encoding/json"

	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/series"
)

// universe parses synthetic names (series.Index) rather than looking them up: a million symbols need no map.
type universe struct {
	names   []string                   // len ≤ MaxSymbols or the replay's symbol count
	byName  map[string]int             // replay only; same bound
	prefix  string                     // synthetic only
	entries map[string]json.RawMessage // replay only: subscribe-status entries seen in the recording
}

// symbolEntry mirrors the live feed: upper-case type names here, title case in price events.
type symbolEntry struct {
	Symbol   string `json:"symbol"`
	Exchange string `json:"exchange"`
	Type     string `json:"type"`
}

func syntheticUniverse(prefix string, n int) *universe {
	u := &universe{names: make([]string, n), prefix: prefix}
	for i := range u.names {
		u.names[i] = series.Name(prefix, i, n)
	}

	return u
}

// replayUniverse indexes names in the order given; entries may be nil.
func replayUniverse(names []string, entries map[string]json.RawMessage) *universe {
	u := &universe{names: names, byName: make(map[string]int, len(names)), entries: entries}
	for i, name := range names {
		u.byName[name] = i
	}

	return u
}

func (u *universe) size() int { return len(u.names) }

func (u *universe) lookup(name string) (int, bool) {
	if u.byName != nil {
		i, ok := u.byName[name]
		return i, ok
	}

	return series.Index(u.prefix, name, len(u.names))
}

func (u *universe) entry(i int) json.RawMessage {
	name := u.names[i]
	if raw, ok := u.entries[name]; ok {
		return raw
	}

	e := symbolEntry{Symbol: name, Exchange: "SIM", Type: "SYNTHETIC"}
	if u.byName != nil {
		e.Exchange, e.Type = "REPLAY", "REPLAY"
	}
	raw, _ := json.Marshal(e) // a struct of strings always marshals

	return raw
}
