package indicator

// ring holds the last len(buf) closes; memory is bounded by the period.
type ring struct {
	buf   []float64
	next  int
	count int
}

func newRing(size int) *ring { return &ring{buf: make([]float64, size)} }

// push stores price and returns the close it replaced (0 until the ring is full).
func (r *ring) push(price float64) float64 {
	old := r.buf[r.next]
	r.buf[r.next] = price
	r.next = (r.next + 1) % len(r.buf)
	r.count = min(r.count+1, len(r.buf))
	return old
}

func (r *ring) full() bool { return r.count == len(r.buf) }
