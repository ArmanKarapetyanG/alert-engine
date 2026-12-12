package mockfeed

import "time"

func (f *Feed) dropLoop(stop <-chan struct{}) {
	ticker := time.NewTicker(f.cfg.DropConn)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			f.dropAll()
		}
	}
}

func (f *Feed) dropAll() {
	for _, c := range f.registry.snapshot() {
		if f.drop(c) {
			f.stats.drops.Add(1)
		}
	}
}

// drop closes without a close frame once the queue is out, as a kernel sends
// its buffer before the FIN; in a stall the queue is lost with the connection.
func (f *Feed) drop(c *conn) bool {
	now := time.Now()
	if f.stalled(now) {
		return c.kill()
	}

	return c.finish(endDrop, nil, now.Add(lingerTime))
}

// stalled reports a --stall window: the feed writes nothing to any connection, which stays open.
func (f *Feed) stalled(now time.Time) bool {
	return f.stallLeft(now) > 0
}

// stallLeft is 0 outside a stall window; the end of the run ends every stall.
func (f *Feed) stallLeft(now time.Time) time.Duration {
	if f.cfg.Stall <= 0 || f.stopping.Load() {
		return 0
	}
	elapsed := now.Sub(f.start)
	if elapsed < f.cfg.StallEvery || elapsed%f.cfg.StallEvery >= f.cfg.Stall {
		return 0
	}

	return f.cfg.Stall - elapsed%f.cfg.StallEvery
}

// stalls is how many stall windows have begun by now.
func (f *Feed) stalls(now time.Time) uint64 {
	if f.cfg.Stall <= 0 {
		return 0
	}

	return uint64(now.Sub(f.start) / f.cfg.StallEvery)
}
