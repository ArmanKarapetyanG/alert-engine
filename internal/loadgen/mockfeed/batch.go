package mockfeed

import (
	"math/bits"
	"time"
)

const (
	// maxBatchTicks bounds one batch, and with it the time the registry lock
	// and the connections' locks are held (about 0.1 ms).
	maxBatchTicks = 2048
	// wake is the pump's pacing interval: credits accrue once per wake-up.
	wake = time.Millisecond
	// catchUp is how much backlog the pump may still send after a stall;
	// anything older is dropped and counted as behind.
	catchUp = 50 * time.Millisecond
)

// visit is what the pump knows of a connection within one batch.
type visit uint8

const (
	unseen visit = iota // not met yet in this batch
	held                // the pump holds its lock: frames go into its queue
	full                // its queue reached queueLimit: it misses frames
	gone                // closing or closed: it gets nothing more
)

// batcher queues a batch's frames for the subscribers of each symbol. Both
// pumps use it from their goroutine; the connections' writers send the
// queues, so the pump never waits on a socket.
type batcher struct {
	reg     *registry
	pending []*conn // connections met in this batch; len ≤ maxConns
	ready   []*conn // subscribers taking the current frame; len ≤ maxConns
	full    int     // subscribers of the current frame that miss it
	yielded bool    // a queue filled up in this batch, which stopped there
	skipped uint64  // frames a full connection missed while others got them
}

// pick chooses the subscribers of symbol i that take a frame now and reports
// whether there is one, so a pump builds a tick, and advances its walk, only
// when the tick has somewhere to go. A connection whose queue was full when
// the batch met it misses the frame (full). One whose queue fills up during
// the batch is keeping up with it, so instead the batch yields: pick is false
// with yielded set, and the pump goes on once the writer has taken the queue.
//
// The first time a batch meets a connection it takes the connection's lock
// and keeps it until release: the connection cannot start closing in the
// middle of a batch, so a drop or a close frame always comes after the ticks
// already queued. No lock is ever held across socket I/O, so this waits at
// most for a writer swapping buffers. reg.mu must be held.
func (b *batcher) pick(i int) bool {
	b.ready, b.full = b.ready[:0], 0
	for w, word := range b.reg.mask(i) {
		for word != 0 {
			c := b.reg.slots[w*64+bits.TrailingZeros64(word)]
			word &= word - 1
			if c.state == unseen {
				b.meet(c)
			}
			switch {
			case c.state == held && len(c.out) >= queueLimit:
				b.ready, b.full, b.yielded = b.ready[:0], 0, true
				return false
			case c.state == held:
				b.ready = append(b.ready, c)
			case c.state == full:
				b.full++
			}
		}
	}

	return len(b.ready) > 0
}

func (b *batcher) meet(c *conn) {
	b.pending = append(b.pending, c)
	c.mu.Lock()
	switch {
	case c.dead || c.end != open:
		c.state = gone
	case len(c.out) >= queueLimit:
		c.state = full
	default:
		c.state = held
		return // the lock is kept until release
	}
	c.mu.Unlock()
}

// send queues frames for the subscribers pick chose.
func (b *batcher) send(frames []byte) {
	for _, c := range b.ready {
		c.out = append(c.out, frames...)
	}
}

// release ends a batch: the connections it holds are unlocked and their
// writers woken. Call it before reg.mu is released, so a subscription change
// lands between two batches and a reply queued after it follows every frame
// of the batches before it.
func (b *batcher) release() {
	for _, c := range b.pending {
		if c.state == held {
			c.mu.Unlock()
			c.signal()
		}
		c.state = unseen
	}
	clear(b.pending)
	b.pending = b.pending[:0]
	clear(b.ready[:cap(b.ready)]) // do not keep closed connections alive
	b.ready = b.ready[:0]
}
