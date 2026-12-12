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
	writeBufferSize = 64 << 10
	// queueLimit is the backlog in bytes at which the pump stops queuing frames for a slow connection.
	queueLimit = 256 << 10
	// replyLimit is the backlog in bytes beyond which a reply drops a client that reads nothing.
	replyLimit = queueLimit + 512<<10
	// lingerTime bounds a connection's last writes and the wait for the client's close frame or EOF.
	lingerTime        = time.Second
	goAwayReadTimeout = 2 * lingerTime
	stoppedReason     = "feed stopped"
)

type ending uint8

const (
	endNone  ending = iota
	endClose        // a close frame is the last thing queued
	endDrop         // the socket closes once the queue is out, without a close frame
)

// conn is one client. Only its writer goroutine writes to the socket; the pump
// and the read loop queue whole frames under mu, never held across socket I/O.
type conn struct {
	socket net.Conn
	reader *bufio.Reader
	slot   int // set by registry.register, fixed afterwards

	mu       sync.Mutex // guards queue, end, dead and deadline
	queue    []byte
	end      ending // set once, by finish
	dead     bool
	deadline time.Time // of every write once the connection is ending

	wake chan struct{} // capacity 1
	quit chan struct{} // closed by kill
	done chan struct{} // closed when the writer returns

	writer *bufio.Writer // writer goroutine only
	spare  []byte        // writer goroutine only: reused as queue

	visit visit // pump goroutine only
}

func newConn(socket net.Conn, reader *bufio.Reader) *conn {
	return &conn{
		socket: socket,
		reader: reader,
		writer: bufio.NewWriterSize(socket, writeBufferSize),
		wake:   make(chan struct{}, 1),
		quit:   make(chan struct{}),
		done:   make(chan struct{}),
	}
}

// readLoop unregisters the connection only after its writer returned: the count covers both goroutines.
func (f *Feed) readLoop(c *conn) {
	defer func() {
		c.kill()
		<-c.done
		f.registry.unregister(c)
	}()

	frames := ws.NewReader(c.reader, f.cfg.MaxMessage)
	for {
		op, payload, err := frames.Next()
		if err != nil {
			var protocolErr *ws.ProtocolError
			if errors.As(err, &protocolErr) {
				c.close(protocolErr.Code, protocolErr.Reason, true)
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
			c.close(code, "", false)

			return
		default:
			f.handle(c, payload)
		}
	}
}

// reply drops a client that keeps sending commands but reads nothing once its queue passes replyLimit.
func (f *Feed) reply(c *conn, frame []byte) {
	c.mu.Lock()
	if c.dead || c.end != endNone {
		c.mu.Unlock()
		return
	}
	if len(c.queue) > replyLimit {
		c.mu.Unlock()
		if c.kill() {
			f.stats.writeErrors.Add(1)
		}

		return
	}
	c.queue = append(c.queue, frame...)
	c.mu.Unlock()
	c.signal()
}

// close queues the close frame last. With linger it keeps reading, so unread
// bytes do not turn the close into a reset that destroys the frame.
func (c *conn) close(code uint16, reason string, linger bool) {
	c.finish(endClose, ws.AppendClose(nil, code, reason), time.Now().Add(lingerTime))

	timer := time.NewTimer(lingerTime)
	select {
	case <-c.done:
	case <-timer.C: // a stall holds the writer
	}
	timer.Stop()

	if linger && c.alive() {
		ws.Linger(c.socket, c.reader, lingerTime)
	}
	c.kill()
}

// goAway queues close 1001 behind the last ticks and bounds the wait for the client's answer.
func (c *conn) goAway() {
	c.finish(endClose, ws.AppendClose(nil, ws.CloseGoingAway, stoppedReason), time.Now().Add(lingerTime))
	_ = c.socket.SetReadDeadline(time.Now().Add(goAwayReadTimeout))
}

// finish queues frame as the connection's last and reports false when it is already ending or dead.
func (c *conn) finish(how ending, frame []byte, deadline time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.dead || c.end != endNone {
		return false
	}
	c.end, c.deadline = how, deadline
	c.queue = append(c.queue, frame...)
	_ = c.socket.SetWriteDeadline(deadline) // also cuts short a write in progress
	c.signal()

	return true
}

// kill closes the socket and reports whether this call did it; the caller must not hold mu.
func (c *conn) kill() bool {
	c.mu.Lock()
	if c.dead {
		c.mu.Unlock()
		return false
	}
	c.dead = true
	c.mu.Unlock()
	close(c.quit)
	_ = c.socket.Close()

	return true
}

func (c *conn) alive() bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	return !c.dead
}

// signal wakes the writer; a wake-up already pending covers this one too.
func (c *conn) signal() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}
