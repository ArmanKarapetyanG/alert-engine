package mockfeed

import (
	"sync"
	"sync/atomic"
)

// registry is who is subscribed to what. Connections live in numbered slots
// and a symbol's subscribers are a bit mask over the slots, so fan-out is a
// scan of set bits and a firehose connection costs one bit per symbol.
//
// Lock order: registry.mu, then conn.mu, and neither is ever held across
// socket I/O, so a client that stops reading cannot freeze the registry. The
// pump holds mu while it builds a batch, so a subscription change lands
// between two batches; a subscribe reply is queued under mu, so it reaches
// the client before the first tick of the symbols it confirms.
type registry struct {
	mu       sync.Mutex
	words    int      // mask words per symbol: ceil(maxConns / 64)
	masks    []uint64 // symbols × words; bit s of symbol i: slot s is subscribed
	active   []int32  // symbols with a subscriber, in round-robin order; len ≤ symbols
	pos      []int32  // index of each symbol in active, -1 if absent; len = symbols
	cursor   int      // next position in active
	slots    []*conn  // len = maxConns; nil is free
	counts   []int    // per slot: number of subscribed symbols
	reserved int      // admitted connections still in the handshake
	live     int
	closing  bool

	nactive atomic.Int64   // len(active), read by the pump without the lock
	conns   sync.WaitGroup // registered connections: their read loops and writers
}

func newRegistry(symbols, maxConns int) *registry {
	words := (maxConns + 63) / 64
	r := &registry{
		words:  words,
		masks:  make([]uint64, symbols*words),
		pos:    make([]int32, symbols),
		slots:  make([]*conn, maxConns),
		counts: make([]int, maxConns),
	}
	for i := range r.pos {
		r.pos[i] = -1
	}

	return r
}

// reserve admits a connection before its handshake; false means the server
// is full or stopping and the request gets 503.
func (r *registry) reserve() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closing || r.live+r.reserved >= len(r.slots) {
		return false
	}
	r.reserved++

	return true
}

// release returns a reservation whose handshake failed.
func (r *registry) release() {
	r.mu.Lock()
	r.reserved--
	r.mu.Unlock()
}

// register gives a reserved connection a slot, subscribed to every symbol
// when all is set. It is false once the feed is stopping.
func (r *registry) register(c *conn, all bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reserved--
	if r.closing {
		return false
	}
	for s, held := range r.slots {
		if held == nil {
			r.slots[s], c.slot = c, s
			r.live++
			r.conns.Add(1)
			if all {
				for i := range r.pos {
					r.subscribe(s, i)
				}
			}
			return true
		}
	}
	panic("mockfeed: no free slot for a reserved connection")
}

// unregister drops a connection's subscriptions and frees its slot. Only its
// read loop calls it, once, on the way out.
func (r *registry) unregister(c *conn) {
	r.mu.Lock()
	r.reset(c.slot)
	r.slots[c.slot] = nil
	r.live--
	r.mu.Unlock()
	r.conns.Done()
}

// close refuses new connections and returns the live ones.
func (r *registry) close() []*conn {
	r.mu.Lock()
	r.closing = true
	r.mu.Unlock()

	return r.snapshot()
}

// snapshot returns the live connections; len ≤ maxConns.
func (r *registry) snapshot() []*conn {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*conn, 0, r.live)
	for _, c := range r.slots {
		if c != nil {
			out = append(out, c)
		}
	}

	return out
}

// usage returns the live connections and the symbols with a subscriber.
func (r *registry) usage() (conns, symbols int) {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.live, len(r.active)
}

// The methods below need r.mu held.

func (r *registry) mask(i int) []uint64 {
	return r.masks[i*r.words : (i+1)*r.words]
}

func (r *registry) subscribed(i int) bool {
	for _, w := range r.mask(i) {
		if w != 0 {
			return true
		}
	}

	return false
}

func (r *registry) subscribe(slot, i int) {
	word, bit := &r.masks[i*r.words+slot/64], uint64(1)<<(slot%64)
	if *word&bit != 0 {
		return
	}
	if !r.subscribed(i) {
		r.pos[i] = int32(len(r.active))
		r.active = append(r.active, int32(i))
		r.nactive.Store(int64(len(r.active)))
	}
	*word |= bit
	r.counts[slot]++
}

func (r *registry) unsubscribe(slot, i int) {
	word, bit := &r.masks[i*r.words+slot/64], uint64(1)<<(slot%64)
	if *word&bit == 0 {
		return
	}
	*word &^= bit
	r.counts[slot]--
	if r.subscribed(i) {
		return
	}
	// Swap-remove from the round-robin list.
	p, last := r.pos[i], len(r.active)-1
	moved := r.active[last]
	r.active[p], r.pos[moved] = moved, p
	r.active, r.pos[i] = r.active[:last], -1
	r.nactive.Store(int64(len(r.active)))
}

// reset unsubscribes a slot from everything. It scans all symbols, which is
// a millisecond at a million symbols and happens only on reset and close.
func (r *registry) reset(slot int) {
	for i := 0; i < len(r.pos) && r.counts[slot] > 0; i++ {
		r.unsubscribe(slot, i)
	}
}

// next is the round-robin choice of the next symbol to tick, -1 if none.
func (r *registry) next() int {
	if len(r.active) == 0 {
		return -1
	}
	if r.cursor >= len(r.active) {
		r.cursor = 0
	}
	i := r.active[r.cursor]
	r.cursor++

	return int(i)
}

// again makes the next call to next return the symbol the last one did.
func (r *registry) again() {
	if r.cursor > 0 {
		r.cursor--
	}
}
