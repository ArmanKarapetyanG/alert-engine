package mockfeed

import "time"

// writeLoop is a connection's only writer; a write that fails or times out drops the connection.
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

// writeQueued reports false when the writer is done: the connection died, or it ended and everything is out.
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
		buf, how := c.queue, c.end
		if len(buf) == 0 {
			c.mu.Unlock()
			if how == endDrop {
				c.kill()
			}

			return how == endNone
		}
		c.queue = c.spare[:0]
		if len(buf) >= queueLimit { // the pump stopped at this queue: it may refill it while this writes
			select {
			case f.room <- struct{}{}:
			default:
			}
		}

		deadline := time.Now().Add(f.writeTimeout)
		if !c.deadline.IsZero() && c.deadline.Before(deadline) {
			deadline = c.deadline
		}
		err := c.socket.SetWriteDeadline(deadline)
		c.mu.Unlock()

		if err == nil {
			_, err = c.writer.Write(buf)
		}
		if err == nil {
			err = c.writer.Flush()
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

// sitOutStall holds the writer while a --stall window lasts: nothing queued is lost, as on a stalled network.
func (f *Feed) sitOutStall(c *conn) bool {
	for {
		left := f.stallLeft(time.Now())
		if left <= 0 {
			return true
		}
		timer := time.NewTimer(left)
		select {
		case <-timer.C:
		case <-c.wake:
		case <-c.quit:
			timer.Stop()
			return false
		}
		timer.Stop()
	}
}
