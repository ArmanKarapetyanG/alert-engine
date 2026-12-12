package ws

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"slices"
	"unicode/utf8"
)

// DefaultMaxMessage is the default limit of an assembled client message, in bytes.
const DefaultMaxMessage = 64 << 10

// ProtocolError is a client frame that breaks RFC 6455 or the size limit;
// Code is the close code to answer with.
type ProtocolError struct {
	Code   uint16
	Reason string
}

// Error describes the violation and names the close code that answers it.
func (e *ProtocolError) Error() string {
	return fmt.Sprintf("websocket: %s (close %d)", e.Reason, e.Code)
}

// Reader reads client frames: messages assembled from fragments, and control
// frames as they arrive, even in the middle of a fragmented message.
type Reader struct {
	src   *bufio.Reader
	limit int // longest assembled message, in bytes

	headerBuf  [8]byte
	controlBuf [MaxControlPayload]byte
	message    []byte // cap stays within 2 × limit
	messageOp  byte   // 0 between messages
}

type frameHeader struct {
	fin     bool
	op      byte
	length  uint64 // payload bytes
	maskKey [4]byte
}

// NewReader reads frames from br; a message longer than limit bytes is
// refused with close 1009.
func NewReader(br *bufio.Reader, limit int) *Reader {
	return &Reader{src: br, limit: limit}
}

// Next returns the next complete message or control frame with its payload,
// valid until the next call. A *ProtocolError means the connection must be
// closed with its code.
func (r *Reader) Next() (byte, []byte, error) {
	for {
		h, err := r.readHeader()
		if err != nil {
			return 0, nil, err
		}

		switch h.op {
		case OpClose, OpPing, OpPong:
			payload, err := r.readControl(h)
			return h.op, payload, err
		case OpText, OpBinary:
			if r.messageOp != 0 {
				return 0, nil, violation("new message inside a fragmented one")
			}
			r.message = r.message[:0]
			if err = r.appendPayload(h); err != nil {
				return 0, nil, err
			}
			r.messageOp = h.op
		case OpContinuation:
			if r.messageOp == 0 {
				return 0, nil, violation("continuation frame without a message")
			}
			if err = r.appendPayload(h); err != nil {
				return 0, nil, err
			}
		default:
			return 0, nil, violation(fmt.Sprintf("reserved opcode %#x", h.op))
		}

		// UTF-8 (RFC 6455 §8.1) is checked once the message is whole, because a
		// character may straddle two fragments.
		if h.fin {
			op := r.messageOp
			r.messageOp = 0
			if op == OpText && !utf8.Valid(r.message) {
				return 0, nil, &ProtocolError{Code: CloseInvalidPayload, Reason: "text message is not valid UTF-8"}
			}

			return op, r.message, nil
		}
	}
}

func (r *Reader) readHeader() (frameHeader, error) {
	var h frameHeader
	if _, err := io.ReadFull(r.src, r.headerBuf[:2]); err != nil {
		return h, err
	}
	b0, b1 := r.headerBuf[0], r.headerBuf[1]
	if b0&rsvBits != 0 {
		return h, violation("reserved bits set without an extension")
	}
	if b1&maskBit == 0 {
		return h, violation("unmasked client frame")
	}

	h.fin, h.op = b0&finBit != 0, b0&opcodeBits
	switch n := b1 & lengthBits; n {
	case length16:
		if _, err := io.ReadFull(r.src, r.headerBuf[:2]); err != nil {
			return h, err
		}
		h.length = uint64(binary.BigEndian.Uint16(r.headerBuf[:2]))
	case length64:
		if _, err := io.ReadFull(r.src, r.headerBuf[:8]); err != nil {
			return h, err
		}
		if h.length = binary.BigEndian.Uint64(r.headerBuf[:8]); h.length>>63 != 0 {
			return h, violation("64-bit length with the top bit set")
		}
	default:
		h.length = uint64(n)
	}

	_, err := io.ReadFull(r.src, h.maskKey[:])

	return h, err
}

func (r *Reader) readControl(h frameHeader) ([]byte, error) {
	if !h.fin {
		return nil, violation("fragmented control frame")
	}
	if h.length > MaxControlPayload {
		return nil, violation("control frame longer than 125 bytes")
	}
	if h.op == OpClose && h.length == 1 {
		return nil, violation("close frame with a 1-byte payload")
	}

	payload := r.controlBuf[:h.length]
	if _, err := io.ReadFull(r.src, payload); err != nil {
		return nil, err
	}
	unmask(payload, h.maskKey)

	// A status code nobody may send is refused rather than echoed in the answer.
	if code, ok := CloseCode(payload); h.op == OpClose && ok {
		if !ValidCloseCode(code) {
			return nil, violation(fmt.Sprintf("close code %d may not be sent", code))
		}
		if !utf8.Valid(payload[closeCodeSize:]) {
			return nil, &ProtocolError{Code: CloseInvalidPayload, Reason: "close reason is not valid UTF-8"}
		}
	}

	return payload, nil
}

// The size limit is checked before reading, so an oversized message is never buffered.
func (r *Reader) appendPayload(h frameHeader) error {
	if h.length > uint64(r.limit-len(r.message)) {
		return &ProtocolError{Code: CloseTooBig, Reason: fmt.Sprintf("message longer than %d bytes", r.limit)}
	}

	start := len(r.message)
	r.message = slices.Grow(r.message, int(h.length))[:start+int(h.length)]
	if _, err := io.ReadFull(r.src, r.message[start:]); err != nil {
		return err
	}
	unmask(r.message[start:], h.maskKey)

	return nil
}

func violation(reason string) error {
	return &ProtocolError{Code: CloseProtocolError, Reason: reason}
}

// unmask undoes the client's masking in place (RFC 6455 §5.3).
func unmask(payload []byte, key [4]byte) {
	for i := range payload {
		payload[i] ^= key[i&3]
	}
}
