package ws

import (
	"encoding/binary"
	"fmt"
)

// Opcodes of RFC 6455 §5.2.
const (
	OpContinuation byte = 0x0
	OpText         byte = 0x1
	OpBinary       byte = 0x2
	OpClose        byte = 0x8
	OpPing         byte = 0x9
	OpPong         byte = 0xA
)

// Close codes of RFC 6455 §7.4.1 that the feed sends.
const (
	CloseNormal         uint16 = 1000
	CloseGoingAway      uint16 = 1001
	CloseProtocolError  uint16 = 1002
	CloseInvalidPayload uint16 = 1007
	CloseTooBig         uint16 = 1009
)

const (
	// MaxMessage is the default bound of an assembled client message. Client
	// messages are subscribe commands; 64 KiB names about 6 500 symbols. The
	// live feed takes up to 1 MB, so a caller may pass a larger limit to
	// NewReader.
	MaxMessage = 64 << 10
	// MaxControl is the payload limit of a control frame (RFC 6455 §5.5).
	MaxControl = 125
	// Reserve is the room Seal needs in front of a payload.
	Reserve = 4

	finBit  = 0x80
	rsvBits = 0x70
	maskBit = 0x80
)

// AppendHeader appends the header of a final, unmasked frame carrying n
// payload bytes: 2 bytes below 126, 4 below 65536, 10 above.
func AppendHeader(dst []byte, op byte, n int) []byte {
	switch {
	case n < 126:
		return append(dst, finBit|op, byte(n))
	case n < 1<<16:
		return append(dst, finBit|op, 126, byte(n>>8), byte(n))
	default:
		return binary.BigEndian.AppendUint64(append(dst, finBit|op, 127), uint64(n))
	}
}

// AppendFrame appends a whole final, unmasked frame.
func AppendFrame(dst []byte, op byte, payload []byte) []byte {
	return append(AppendHeader(dst, op, len(payload)), payload...)
}

// Seal turns buf, Reserve spare bytes followed by a payload shorter than
// 65536 bytes, into a frame in place and returns it. The price pump builds a
// payload before it knows its length; Seal then writes the header into the
// room in front of it instead of copying the payload behind a header.
func Seal(buf []byte, op byte) []byte {
	n := len(buf) - Reserve
	switch {
	case n < 126:
		buf[2], buf[3] = finBit|op, byte(n)
		return buf[2:]
	case n < 1<<16:
		buf[0], buf[1], buf[2], buf[3] = finBit|op, 126, byte(n>>8), byte(n)
		return buf
	default:
		panic(fmt.Sprintf("ws: Seal with a %d-byte payload", n))
	}
}

// AppendClose appends a close frame with a status code and a reason, cut to
// fit the control frame limit.
func AppendClose(dst []byte, code uint16, reason string) []byte {
	if len(reason) > MaxControl-2 {
		reason = reason[:MaxControl-2]
	}
	dst = AppendHeader(dst, OpClose, 2+len(reason))
	dst = binary.BigEndian.AppendUint16(dst, code)

	return append(dst, reason...)
}

// CloseCode reads the status code of a close frame payload; ok is false when
// the payload carries none.
func CloseCode(payload []byte) (code uint16, ok bool) {
	if len(payload) < 2 {
		return 0, false
	}

	return binary.BigEndian.Uint16(payload), true
}

// ValidCloseCode reports whether a peer may put code in a close frame: the
// codes RFC 6455 §7.4.1 and the IANA registry define, and 3000-4999 for
// libraries and applications. 1004 is reserved, 1005, 1006 and 1015 only
// describe a state and must never be sent, and the rest below 3000 is
// reserved for the protocol, so echoing any of them would be an error.
func ValidCloseCode(code uint16) bool {
	switch {
	case code >= 1000 && code <= 1003, code >= 1007 && code <= 1014, code >= 3000 && code <= 4999:
		return true
	default:
		return false
	}
}
