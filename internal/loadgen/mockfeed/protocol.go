package mockfeed

import (
	"bytes"
	"encoding/json"
	"strings"

	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/ws"
)

// heartbeatFrame is the live feed's answer to {"action":"heartbeat"}.
var heartbeatFrame = ws.AppendFrame(nil, ws.OpText, []byte(`{"event":"heartbeat","status":"ok"}`))

// clientMessage is a command of the Twelve Data price stream.
type clientMessage struct {
	Action string `json:"action"`
	Params struct {
		Symbols json.RawMessage `json:"symbols"`
	} `json:"params"`
}

// subscribeStatus keeps nil slices: the live feed sends null for "fails" when nothing failed.
type subscribeStatus struct {
	Event   string            `json:"event"`
	Status  string            `json:"status"`
	Success []json.RawMessage `json:"success"`
	Fails   []failedSymbol    `json:"fails"`
}

type failedSymbol struct {
	Symbol string `json:"symbol"`
}

// handle counts and drops anything the feed cannot read, as a lenient server would.
func (f *Feed) handle(c *conn, msg []byte) {
	var m clientMessage
	if err := json.Unmarshal(msg, &m); err != nil {
		f.stats.ignored.Add(1)
		return
	}
	switch m.Action {
	case "heartbeat":
		f.reply(c, heartbeatFrame)
	case "reset":
		f.reset(c)
	case "subscribe", "unsubscribe":
		names, ok := parseSymbols(m.Params.Symbols)
		if !ok {
			f.stats.ignored.Add(1)
			return
		}
		if m.Action == "subscribe" {
			f.subscribe(c, names)
		} else {
			f.unsubscribe(c, names)
		}
	default:
		f.stats.ignored.Add(1)
	}
}

// subscribe queues its answer under the registry lock, so no tick of a newly added symbol overtakes it.
func (f *Feed) subscribe(c *conn, names []string) {
	status := subscribeStatus{Event: "subscribe-status", Status: "ok"}
	f.registry.mu.Lock()
	defer f.registry.mu.Unlock()
	for _, name := range names {
		i, ok := f.universe.lookup(name)
		if !ok {
			status.Fails = append(status.Fails, failedSymbol{Symbol: name})
			continue
		}
		f.registry.subscribe(c.slot, i)
		status.Success = append(status.Success, f.universe.entry(i))
	}
	if len(status.Fails) > 0 {
		status.Status = "warning"
	}
	payload, err := json.Marshal(status)
	if err != nil { // strings and raw JSON the feed produced: cannot fail
		panic(err)
	}
	f.reply(c, ws.AppendFrame(nil, ws.OpText, payload))
}

// unsubscribe sends no answer: the live feed's is not known, and a client syncs with a heartbeat.
func (f *Feed) unsubscribe(c *conn, names []string) {
	f.registry.mu.Lock()
	defer f.registry.mu.Unlock()
	for _, name := range names {
		if i, ok := f.universe.lookup(name); ok {
			f.registry.unsubscribe(c.slot, i)
		}
	}
}

func (f *Feed) reset(c *conn) {
	f.registry.mu.Lock()
	f.registry.reset(c.slot)
	f.registry.mu.Unlock()
}

func parseSymbols(raw json.RawMessage) ([]string, bool) {
	raw = bytes.TrimSpace(raw)
	var names []string
	switch {
	case len(raw) > 0 && raw[0] == '"':
		names = symbolsFromList(raw)
	case len(raw) > 0 && raw[0] == '[':
		names = symbolsFromObjects(raw)
	}

	return names, len(names) > 0
}

// symbolsFromList reads the short form, "A,B": a comma-separated string.
func symbolsFromList(raw json.RawMessage) []string {
	var list string
	if json.Unmarshal(raw, &list) != nil {
		return nil
	}
	var names []string
	for name := range strings.SplitSeq(list, ",") {
		if name = strings.TrimSpace(name); name != "" {
			names = append(names, name)
		}
	}

	return names
}

// symbolsFromObjects reads the extended form: [{"symbol": "A", "exchange": ...}].
func symbolsFromObjects(raw json.RawMessage) []string {
	var list []struct {
		Symbol string `json:"symbol"`
	}
	if json.Unmarshal(raw, &list) != nil {
		return nil
	}
	var names []string
	for _, item := range list {
		if name := strings.TrimSpace(item.Symbol); name != "" {
			names = append(names, name)
		}
	}

	return names
}
