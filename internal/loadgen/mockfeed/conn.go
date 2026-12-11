package mockfeed

import (
	"bufio"
	"errors"
	"net"
	"sync"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/ws"
)

const (
	// writeBuffer is the per-connection buffer every write goes through.
	writeBuffer = 64 << 10
	// queueLimit is the backlog at which the pump stops queuing frames for a
	// connection: a client that reads slower than the feed sends misses
	// frames instead of holding up the others. It is about 2000 price
	// frames, several batches of a 300 000/s firehose.
	queueLimit = 256 << 10
	// replyLimit is the backlog beyond which a reply drops the connection: the
	// client keeps sending commands but reads nothing. The pump overshoots
	// queueLimit by at most one tick's frames (under 128 KiB even in replay),
	// so a client that reads never comes near it. The queue holds at most
	// replyLimit plus one reply.
	replyLimit = queueLimit + 512<<10
	// lingerTime bounds the end of a connection: its last writes, and the
	// wait for the client's close frame or EOF.
	lingerTime = time.Second
)

// ending says how the feed is closing a connection.
type ending uint8

const (
	open     ending = iota
	closing         // a close frame is the last thing queued
	dropping        // the socket closes once the queue is out, without a close frame
)

// conn is one client. Its read loop runs in the HTTP handler goroutine that
// upgraded it, and its writer in a goroutine of its own. The pump and the
// read loop never touch the socket: they queue whole frames under mu, and
// the writer sends the queue in order, so frames never interleave. mu is
// never held across socket I/O, so a client that stops reading stalls only
// its own writer, never the pump, the registry or other clients.
type conn struct {
	nc   net.Conn
	br   *bufio.Reader
	slot int // set by registry.register, fixed afterwards

	mu    sync.Mutex
	out   []byte    // frames for the writer: see queueLimit and replyLimit
	end   ending    // set once, by finish
	dead  bool      // the socket is closed: nothing more is queued or written
	limit time.Time // deadline of every write once the connection is ending

	wake chan struct{} // capacity 1: out or end changed
	quit chan struct{} // closed by kill
	done chan struct{} // closed when the writer returns

	bw    *bufio.Writer // writer goroutine only; writeBuffer bytes
	spare []byte        // writer goroutine only: the buffer it wrote last, reused as out

	state visit // pump goroutine only: this connection in the current batch
}

func newConn(nc net.Conn, br *bufio.Reader) *conn {
	return &conn{
		nc: nc, br: br, bw: bufio.NewWriterSize(nc, writeBuffer),
		wake: make(chan struct{}, 1), quit: make(chan struct{}), done: make(chan struct{}),
	}
}

// signal wakes the writer; a wake-up already pending covers this one too.
func (c *conn) signal() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// kill closes the socket without a close frame, as a network failure would,
// and reports whether this call did it. Whatever is still queued is lost.
// The caller must not hold mu.
func (c *conn) kill() bool {
	c.mu.Lock()
	if c.dead {
		c.mu.Unlock()
		return false
	}
	c.dead = true
	c.mu.Unlock()
	close(c.quit)
	_ = c.nc.Close()

	return true
}

func (c *conn) alive() bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	return !c.dead
}

// finish starts the end of a connection: frame, if any, is queued as the
// last thing it sends, nothing is queued after it, and every write from now
// on must be done by deadline. It is false when the connection is already
// ending or dead.
func (c *conn) finish(how ending, frame []byte, deadline time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.dead || c.end != open {
		return false
	}
	c.end, c.limit = how, deadline
	c.out = append(c.out, frame...)
	_ = c.nc.SetWriteDeadline(deadline) // also cuts short a write in progress
	c.signal()

	return true
}

// serve is the read loop: client frames in, replies queued, until the
// client leaves or breaks the protocol. The connection is unregistered only
// after its writer returned, so the registry's count covers both goroutines.
func (f *Feed) serve(c *conn) {
	defer func() {
		c.kill()
		<-c.done
		f.reg.unregister(c)
	}()
	rd := ws.NewReader(c.br, f.cfg.MaxMessage)
	for {
		op, payload, err := rd.Next()
		if err != nil {
			var pe *ws.ProtocolError
			if errors.As(err, &pe) {
				f.closeConn(c, pe.Code, pe.Reason, true)
			}
			return
		}
		switch op {
		case ws.OpPing:
			f.reply(c, ws.AppendFrame(nil, ws.OpPong, payload))
		case ws.OpPong:
		case ws.OpClose:
			code, ok := ws.CloseCode(payload) // the reader refused codes nobody may send
			if !ok {
				code = ws.CloseNormal
			}
			f.closeConn(c, code, "", false)
			return
		default:
			f.handle(c, payload)
		}
	}
}

// reply queues a frame from the read loop behind everything queued before
// it. During a stall the writer holds it until the stall ends. A client
// that keeps sending commands but reads nothing is dropped once its queue
// passes replyLimit.
func (f *Feed) reply(c *conn, frame []byte) {
	c.mu.Lock()
	if c.dead || c.end != open {
		c.mu.Unlock()
		return
	}
	if len(c.out) > replyLimit {
		c.mu.Unlock()
		if c.kill() {
			f.stats.writeErrors.Add(1)
		}
		return
	}
	c.out = append(c.out, frame...)
	c.mu.Unlock()
	c.signal()
}

// closeConn ends a connection from its read loop: the close frame goes out
// behind everything queued, then the socket closes. After the client's own
// close frame the client sends nothing more, so the socket closes as soon as
// the answer is out (RFC 6455 §7.1.1). After a protocol error the client may
// still be sending: the connection lingers, so unread bytes do not turn the
// close into a reset that destroys the close frame.
func (f *Feed) closeConn(c *conn, code uint16, reason string, linger bool) {
	c.finish(closing, ws.AppendClose(nil, code, reason), time.Now().Add(lingerTime))
	t := time.NewTimer(lingerTime)
	select {
	case <-c.done: // the close frame is out, or the writer gave up
	case <-t.C: // a stall holds the writer
	}
	t.Stop()
	if linger && c.alive() {
		ws.Linger(c.nc, c.br, lingerTime)
	}
	c.kill()
}

// goAway sends close 1001 at the end of a run, behind the last ticks. The
// read loop ends when the client answers or when the read deadline passes. A
// client that stopped reading cannot hold the end of the run: finish cuts
// its writes off after lingerTime.
func goAway(c *conn) {
	c.finish(closing, ws.AppendClose(nil, ws.CloseGoingAway, "feed stopped"), time.Now().Add(lingerTime))
	_ = c.nc.SetReadDeadline(time.Now().Add(2 * lingerTime))
}
