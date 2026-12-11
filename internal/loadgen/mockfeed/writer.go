package mockfeed

import "time"

// writeLoop is a connection's only writer. It sends the whole queue with one
// write and one flush through the connection's bufio.Writer, under the
// write timeout; a write that fails or times out drops the connection. It
// returns when the connection is dead or has ended as finish asked.
func (f *Feed) writeLoop(c *conn) {
	defer close(c.done)
	for {
		select {
		case <-c.wake:
		case <-c.quit:
			return
		}
		if !f.writeQueued(c) {
			return
		}
	}
}

// writeQueued writes until the queue is empty. It is false when the writer
// is done: the connection died, or it ended and everything is out.
func (f *Feed) writeQueued(c *conn) bool {
	for {
		if !f.sitOutStall(c) {
			return false
		}
		c.mu.Lock()
		if c.dead {
			c.mu.Unlock()
			return false
		}
		buf, how := c.out, c.end
		if len(buf) == 0 {
			c.mu.Unlock()
			if how == dropping {
				c.kill()
			}
			return how == open
		}
		c.out = c.spare[:0]
		if len(buf) >= queueLimit { // the pump stopped at this queue: it may refill it while this writes
			select {
			case f.room <- struct{}{}:
			default:
			}
		}
		deadline := time.Now().Add(f.writeTimeout)
		if !c.limit.IsZero() && c.limit.Before(deadline) {
			deadline = c.limit
		}
		err := c.nc.SetWriteDeadline(deadline)
		c.mu.Unlock()
		if err == nil {
			_, err = c.bw.Write(buf)
		}
		if err == nil {
			err = c.bw.Flush()
		}
		c.spare = buf[:0]
		if err != nil {
			if c.kill() {
				f.stats.writeErrors.Add(1)
			}
			return false
		}
	}
}

// sitOutStall holds the writer while a --stall window lasts: the client
// hears nothing, but nothing queued is lost, as on a stalled network. A
// wake-up re-checks, so the end of the run ends the wait. It is false when
// the connection died meanwhile.
func (f *Feed) sitOutStall(c *conn) bool {
	for {
		left := f.stallLeft(time.Now())
		if left <= 0 {
			return true
		}
		t := time.NewTimer(left)
		select {
		case <-t.C:
		case <-c.wake:
		case <-c.quit:
			t.Stop()
			return false
		}
		t.Stop()
	}
}

// drop closes a connection as --drop-conn does: no close frame, but what
// was queued before still goes out first, as a kernel sends its socket
// buffer before the FIN. So every tick counted as sent reaches a client that
// keeps reading; one that does not is cut off after lingerTime. In a stall
// the queue is lost with the connection, as on a stalled network.
func (f *Feed) drop(c *conn) bool {
	now := time.Now()
	if f.stalled(now) {
		return c.kill()
	}

	return c.finish(dropping, nil, now.Add(lingerTime))
}
