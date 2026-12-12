package worker

import (
	"encoding/json"
	"math"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/app/market"
)

var heartbeatMessage = []byte(`{"action":"heartbeat"}`)

// serverFrame holds the fields of every server event the feed reads; pointers tell an absent price from zero.
type serverFrame struct {
	Event     string   `json:"event"`
	Symbol    string   `json:"symbol"`
	Price     *float64 `json:"price"`
	Timestamp *float64 `json:"timestamp"`
	Fails     []struct {
		Symbol string `json:"symbol"`
	} `json:"fails"` // null on the live feed when nothing failed
}

// refusal is the JSON body of an upgrade the feed answered with HTTP 200 instead of 101.
type refusal struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type subscription struct {
	Action string `json:"action"`
	Params struct {
		Symbols string `json:"symbols"`
	} `json:"params"`
}

func subscriptionMessage(action, symbols string) []byte {
	m := subscription{Action: action}
	m.Params.Symbols = symbols

	payload, err := json.Marshal(m)
	if err != nil { // two strings: cannot fail
		panic(err)
	}

	return payload
}

// tick converts a price event; ok is false for anything else or a price event missing a field.
// The event's timestamp is the minute the price belongs to; the reader adds when it arrived.
func (f serverFrame) tick() (market.Tick, bool) {
	if f.Event != "price" || f.Symbol == "" || f.Price == nil || f.Timestamp == nil {
		return market.Tick{}, false
	}

	sec, frac := math.Modf(*f.Timestamp)

	return market.Tick{
		Symbol: f.Symbol,
		Price:  *f.Price,
		Time:   time.Unix(int64(sec), int64(math.Round(frac*1e9))).UTC(),
	}, true
}
