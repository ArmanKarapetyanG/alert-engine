package mockfeed

import (
	"math/bits"
	"time"
)

const (
	// maxBatchTicks bounds the time one batch holds the registry lock (about 0.1 ms).
	maxBatchTicks = 2048
	wakeInterval  = time.Millisecond
	// catchUpWindow is the backlog the pump still sends after a stall; older ticks are dropped.
	catchUpWindow = 50 * time.Millisecond
)

// visit is what the pump knows of a connection within one batch.
type visit uint8

const (
	visitUnseen visit = iota
	visitHeld         // the pump holds its lock
	visitFull         // its queue reached queueLimit
	visitGone         // closing or closed
)

// batcher queues a batch's frames for the subscribers of each symbol; pump goroutine only.
type batcher struct {
	registry *registry
	met      []*conn // len ≤ maxConns
	ready    []*conn // len ≤ maxConns
	missed   int     // subscribers that miss the current frame
	yielded  bool    // a queue filled up and stopped the batch
	skipped  uint64  // frames a full connection missed
}

// pick chooses the subscribers of symbol i that take a frame now; the caller holds registry.mu.
func (b *batcher) pick(i int) bool {
	b.ready, b.missed = b.ready[:0], 0
	for w, word := range b.registry.mask(i) {
		for word != 0 {
			c := b.registry.slots[w*wordBits+bits.TrailingZeros64(word)]
			word &= word - 1
			if c.visit == visitUnseen {
				b.meet(c)
			}
			switch {
			case c.visit == visitHeld && len(c.queue) >= queueLimit:
				b.ready, b.missed, b.yielded = b.ready[:0], 0, true
				return false
			case c.visit == visitHeld:
				b.ready = append(b.ready, c)
			case c.visit == visitFull:
				b.missed++
			}
		}
	}

	return len(b.ready) > 0
}

// meet keeps a connection's lock until release, so a drop or a close frame follows the ticks queued.
func (b *batcher) meet(c *conn) {
	b.met = append(b.met, c)
	c.mu.Lock()
	switch {
	case c.dead || c.end != endNone:
		c.visit = visitGone
	case len(c.queue) >= queueLimit:
		c.visit = visitFull
	default:
		c.visit = visitHeld
		return // the lock is kept until release
	}
	c.mu.Unlock()
}

func (b *batcher) send(frames []byte) {
	for _, c := range b.ready {
		c.queue = append(c.queue, frames...)
	}
}

// release must run before registry.mu is released, so a subscription change lands between two batches.
func (b *batcher) release() {
	for _, c := range b.met {
		if c.visit == visitHeld {
			c.mu.Unlock()
			c.signal()
		}
		c.visit = visitUnseen
	}
	clear(b.met)
	b.met = b.met[:0]
	clear(b.ready[:cap(b.ready)]) // do not keep closed connections alive
	b.ready = b.ready[:0]
}
