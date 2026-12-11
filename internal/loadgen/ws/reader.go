package ws

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"slices"
	"unicode/utf8"
)

// ProtocolError is a client frame that breaks RFC 6455 or the size limit;
// Code is the close code to answer with.
type ProtocolError struct {
	Code   uint16
	Reason string
}

func (e *ProtocolError) Error() string {
	return fmt.Sprintf("websocket: %s (close %d)", e.Reason, e.Code)
}

func violation(reason string) error {
	return &ProtocolError{Code: CloseProtocolError, Reason: reason}
}

// Reader reads client frames: masked, text and continuation frames assembled
// into messages of at most limit bytes, control frames returned as they
// arrive, even in the middle of a fragmented message.
type Reader struct {
	br     *bufio.Reader
	limit  int
	hdr    [8]byte
	ctl    [MaxControl]byte
	msg    []byte // message being assembled; cap stays within 2 × limit
	fragOp byte   // opcode of the fragmented message in progress, 0 if none
}

// NewReader reads frames from br; a message longer than limit bytes is
// refused with close 1009.
func NewReader(br *bufio.Reader, limit int) *Reader {
	return &Reader{br: br, limit: limit}
}

type header struct {
	fin bool
	op  byte
	n   uint64
	key [4]byte
}

// Next returns the next complete message (OpText or OpBinary) or control
// frame (OpClose, OpPing, OpPong) with its payload, valid until the next
// call. A *ProtocolError means the connection must be closed with its code;
// any other error is the connection's own.
func (r *Reader) Next() (byte, []byte, error) {
	for {
		h, err := r.header()
		if err != nil {
			return 0, nil, err
		}
		switch h.op {
		case OpClose, OpPing, OpPong:
			p, err := r.control(h)
			return h.op, p, err
		case OpText, OpBinary:
			if r.fragOp != 0 {
				return 0, nil, violation("new message inside a fragmented one")
			}
			r.msg = r.msg[:0]
			if err = r.appendPayload(h); err != nil {
				return 0, nil, err
			}
			if h.fin {
				return r.complete(h.op)
			}
			r.fragOp = h.op
		case OpContinuation:
			if r.fragOp == 0 {
				return 0, nil, violation("continuation frame without a message")
			}
			if err = r.appendPayload(h); err != nil {
				return 0, nil, err
			}
			if h.fin {
				op := r.fragOp
				r.fragOp = 0
				return r.complete(op)
			}
		default:
			return 0, nil, violation(fmt.Sprintf("reserved opcode %#x", h.op))
		}
	}
}

// complete returns a whole message. A text message must be UTF-8 (RFC 6455
// §8.1); it is checked once it is whole, because a character may straddle
// two fragments.
func (r *Reader) complete(op byte) (byte, []byte, error) {
	if op == OpText && !utf8.Valid(r.msg) {
		return 0, nil, &ProtocolError{Code: CloseInvalidPayload, Reason: "text message is not valid UTF-8"}
	}

	return op, r.msg, nil
}

func (r *Reader) header() (header, error) {
	var h header
	if _, err := io.ReadFull(r.br, r.hdr[:2]); err != nil {
		return h, err
	}
	b0, b1 := r.hdr[0], r.hdr[1]
	if b0&rsvBits != 0 {
		return h, violation("reserved bits set without an extension")
	}
	if b1&maskBit == 0 {
		return h, violation("unmasked client frame")
	}
	h.fin, h.op = b0&finBit != 0, b0&0x0F
	switch n := b1 & 0x7F; n {
	case 126:
		if _, err := io.ReadFull(r.br, r.hdr[:2]); err != nil {
			return h, err
		}
		h.n = uint64(binary.BigEndian.Uint16(r.hdr[:2]))
	case 127:
		if _, err := io.ReadFull(r.br, r.hdr[:8]); err != nil {
			return h, err
		}
		if h.n = binary.BigEndian.Uint64(r.hdr[:8]); h.n>>63 != 0 {
			return h, violation("64-bit length with the top bit set")
		}
	default:
		h.n = uint64(n)
	}
	_, err := io.ReadFull(r.br, h.key[:])

	return h, err
}

func (r *Reader) control(h header) ([]byte, error) {
	if !h.fin {
		return nil, violation("fragmented control frame")
	}
	if h.n > MaxControl {
		return nil, violation("control frame longer than 125 bytes")
	}
	if h.op == OpClose && h.n == 1 {
		return nil, violation("close frame with a 1-byte payload")
	}
	p := r.ctl[:h.n]
	if _, err := io.ReadFull(r.br, p); err != nil {
		return nil, err
	}
	unmask(p, h.key)
	if h.op == OpClose && len(p) >= 2 {
		// The answer echoes the code, so a code nobody may send is refused
		// here rather than sent back.
		if code := binary.BigEndian.Uint16(p); !ValidCloseCode(code) {
			return nil, violation(fmt.Sprintf("close code %d may not be sent", code))
		}
		if !utf8.Valid(p[2:]) {
			return nil, &ProtocolError{Code: CloseInvalidPayload, Reason: "close reason is not valid UTF-8"}
		}
	}

	return p, nil
}

// appendPayload checks the size limit before reading, so an oversized
// message is refused without buffering it.
func (r *Reader) appendPayload(h header) error {
	if h.n > uint64(r.limit-len(r.msg)) {
		return &ProtocolError{Code: CloseTooBig, Reason: fmt.Sprintf("message longer than %d bytes", r.limit)}
	}
	start := len(r.msg)
	r.msg = slices.Grow(r.msg, int(h.n))[:start+int(h.n)]
	if _, err := io.ReadFull(r.br, r.msg[start:]); err != nil {
		return err
	}
	unmask(r.msg[start:], h.key)

	return nil
}

func unmask(p []byte, key [4]byte) {
	for i := range p {
		p[i] ^= key[i&3]
	}
}
