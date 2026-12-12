package mockfeed

import (
	"sync"
	"sync/atomic"
)

const wordBits = 64

// registry's lock order is registry.mu, then conn.mu; neither is ever held across socket I/O.
type registry struct {
	mu       sync.Mutex // guards the fields below, down to closed
	words    int        // mask words per symbol; never changes
	masks    []uint64   // symbols × words; bit s of symbol i: slot s is subscribed
	active   []int32    // symbols with a subscriber, in round-robin order; len ≤ symbols
	pos      []int32    // index of each symbol in active, -1 if absent
	cursor   int        // next position in active
	slots    []*conn    // len = maxConns; nil is free
	counts   []int      // per slot: number of subscribed symbols
	reserved int        // admitted connections still in the handshake
	live     int
	closed   bool

	activeCount atomic.Int64   // len(active), read by the pump without the lock
	conns       sync.WaitGroup // registered connections: their read loops and writers
}

func newRegistry(symbols, maxConns int) *registry {
	words := (maxConns + wordBits - 1) / wordBits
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

func (r *registry) reserve() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.live+r.reserved >= len(r.slots) {
		return false
	}
	r.reserved++

	return true
}

func (r *registry) release() {
	r.mu.Lock()
	r.reserved--
	r.mu.Unlock()
}

func (r *registry) register(c *conn, all bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reserved--
	if r.closed {
		return false
	}
	c.slot = r.freeSlot()
	r.slots[c.slot] = c
	r.live++
	r.conns.Add(1)
	if all {
		for i := range r.pos {
			r.subscribe(c.slot, i)
		}
	}

	return true
}

// unregister is called only by the connection's read loop, once, on the way out.
func (r *registry) unregister(c *conn) {
	r.mu.Lock()
	r.reset(c.slot)
	r.slots[c.slot] = nil
	r.live--
	r.mu.Unlock()
	r.conns.Done()
}

func (r *registry) close() []*conn {
	r.mu.Lock()
	r.closed = true
	r.mu.Unlock()

	return r.snapshot()
}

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

func (r *registry) usage() (conns, symbols int) {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.live, len(r.active)
}

// freeSlot is called with mu held; a reservation guarantees a free slot.
func (r *registry) freeSlot() int {
	for slot, c := range r.slots {
		if c == nil {
			return slot
		}
	}
	panic("mockfeed: no free slot for a reserved connection")
}

// reset is called with mu held; it scans all symbols, a millisecond at a million.
func (r *registry) reset(slot int) {
	for i := 0; i < len(r.pos) && r.counts[slot] > 0; i++ {
		r.unsubscribe(slot, i)
	}
}

// The caller holds mu.
func (r *registry) subscribe(slot, i int) {
	word, bit := &r.masks[i*r.words+slot/wordBits], uint64(1)<<(slot%wordBits)
	if *word&bit != 0 {
		return
	}
	if !r.subscribed(i) {
		r.activate(i)
	}
	*word |= bit
	r.counts[slot]++
}

// The caller holds mu.
func (r *registry) unsubscribe(slot, i int) {
	word, bit := &r.masks[i*r.words+slot/wordBits], uint64(1)<<(slot%wordBits)
	if *word&bit == 0 {
		return
	}
	*word &^= bit
	r.counts[slot]--
	if !r.subscribed(i) {
		r.deactivate(i)
	}
}

// The caller holds mu.
func (r *registry) activate(i int) {
	r.pos[i] = int32(len(r.active))
	r.active = append(r.active, int32(i))
	r.activeCount.Store(int64(len(r.active)))
}

// The caller holds mu.
func (r *registry) deactivate(i int) {
	at, last := r.pos[i], len(r.active)-1
	moved := r.active[last]
	r.active[at], r.pos[moved] = moved, at
	r.active, r.pos[i] = r.active[:last], -1
	r.activeCount.Store(int64(len(r.active)))
}

// The caller holds mu.
func (r *registry) subscribed(i int) bool {
	for _, w := range r.mask(i) {
		if w != 0 {
			return true
		}
	}

	return false
}

// The caller holds mu.
func (r *registry) mask(i int) []uint64 {
	return r.masks[i*r.words : (i+1)*r.words]
}

// next returns -1 when no symbol has a subscriber. The caller holds mu.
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

// again makes the next call to next repeat the last symbol. The caller holds mu.
func (r *registry) again() {
	if r.cursor > 0 {
		r.cursor--
	}
}
