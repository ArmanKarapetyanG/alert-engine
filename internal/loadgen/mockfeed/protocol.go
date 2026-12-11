package mockfeed

import (
	"bytes"
	"encoding/json"
	"strings"

	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/ws"
)

// heartbeatFrame is the live feed's answer to {"action":"heartbeat"}.
var heartbeatFrame = ws.AppendFrame(nil, ws.OpText, []byte(`{"event":"heartbeat","status":"ok"}`))

// clientMessage is a command of the Twelve Data price stream. symbols is a
// comma-separated string or an array of {"symbol", "exchange", ...} objects.
type clientMessage struct {
	Action string `json:"action"`
	Params struct {
		Symbols json.RawMessage `json:"symbols"`
	} `json:"params"`
}

// subscribeStatus mirrors the live reply. Nil slices marshal as null, which
// is what the live feed sends for "fails" when nothing failed.
type subscribeStatus struct {
	Event   string            `json:"event"`
	Status  string            `json:"status"`
	Success []json.RawMessage `json:"success"`
	Fails   []failedSymbol    `json:"fails"`
}

type failedSymbol struct {
	Symbol string `json:"symbol"`
}

// handle runs one client message. Anything the feed cannot read is counted
// and dropped, as a lenient server would.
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
		f.reg.mu.Lock()
		f.reg.reset(c.slot)
		f.reg.mu.Unlock()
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

// parseSymbols reads both forms of params.symbols. The names are bounded by
// the message size, Config.MaxMessage.
func parseSymbols(raw json.RawMessage) ([]string, bool) {
	raw = bytes.TrimSpace(raw)
	var names []string
	switch {
	case len(raw) > 0 && raw[0] == '"':
		var list string
		if json.Unmarshal(raw, &list) != nil {
			return nil, false
		}
		for name := range strings.SplitSeq(list, ",") {
			if name = strings.TrimSpace(name); name != "" {
				names = append(names, name)
			}
		}
	case len(raw) > 0 && raw[0] == '[':
		var list []struct {
			Symbol string `json:"symbol"`
		}
		if json.Unmarshal(raw, &list) != nil {
			return nil, false
		}
		for _, item := range list {
			if name := strings.TrimSpace(item.Symbol); name != "" {
				names = append(names, name)
			}
		}
	}

	return names, len(names) > 0
}

// subscribe adds the names it knows and answers subscribe-status. The answer
// is queued under the registry lock, so no tick of a newly added symbol can
// overtake it; queuing never waits on the socket, so the lock is not held
// up by a client that stopped reading.
func (f *Feed) subscribe(c *conn, names []string) {
	status := subscribeStatus{Event: "subscribe-status", Status: "ok"}
	f.reg.mu.Lock()
	defer f.reg.mu.Unlock()
	for _, name := range names {
		i, ok := f.uni.lookup(name)
		if !ok {
			status.Fails = append(status.Fails, failedSymbol{Symbol: name})
			continue
		}
		f.reg.subscribe(c.slot, i)
		status.Success = append(status.Success, f.uni.entry(i))
	}
	if len(status.Fails) > 0 {
		status.Status = "warning"
	}
	payload, err := json.Marshal(status)
	if err != nil { // only strings and raw JSON we produced: cannot fail
		panic(err)
	}
	f.reply(c, ws.AppendFrame(nil, ws.OpText, payload))
}

// unsubscribe removes the names it knows. The live feed's answer to it is
// not known, so the mock sends none; a client syncs with a heartbeat.
func (f *Feed) unsubscribe(c *conn, names []string) {
	f.reg.mu.Lock()
	defer f.reg.mu.Unlock()
	for _, name := range names {
		if i, ok := f.uni.lookup(name); ok {
			f.reg.unsubscribe(c.slot, i)
		}
	}
}
