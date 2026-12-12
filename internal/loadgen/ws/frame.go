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
	// MaxControlPayload is the control frame payload limit, in bytes (RFC 6455 §5.5).
	MaxControlPayload = 125
	// Reserve is the number of spare bytes Seal needs in front of a payload.
	Reserve = 4

	closeCodeSize = 2
	maxReasonSize = MaxControlPayload - closeCodeSize
)

// Layout of the first two bytes of a frame (RFC 6455 §5.2).
const (
	finBit     = 0x80
	rsvBits    = 0x70
	opcodeBits = 0x0F
	maskBit    = 0x80
	lengthBits = 0x7F

	length16 = 126 // a 16-bit payload length follows
	length64 = 127 // a 64-bit payload length follows
)

// AppendFrame appends a whole final, unmasked frame.
func AppendFrame(dst []byte, op byte, payload []byte) []byte {
	return append(AppendHeader(dst, op, len(payload)), payload...)
}

// Seal turns buf, Reserve spare bytes followed by a payload, into a final,
// unmasked frame in place. It panics on a payload of 65536 bytes or more.
func Seal(buf []byte, op byte) []byte {
	n := len(buf) - Reserve
	switch {
	case n < length16:
		buf[2], buf[3] = finBit|op, byte(n)
		return buf[2:]
	case n < 1<<16:
		buf[0], buf[1], buf[2], buf[3] = finBit|op, length16, byte(n>>8), byte(n)
		return buf
	default:
		panic(fmt.Sprintf("ws: Seal with a %d-byte payload", n))
	}
}

// AppendClose appends a close frame, its reason cut to fit the control frame limit.
func AppendClose(dst []byte, code uint16, reason string) []byte {
	if len(reason) > maxReasonSize {
		reason = reason[:maxReasonSize]
	}

	dst = AppendHeader(dst, OpClose, closeCodeSize+len(reason))
	dst = binary.BigEndian.AppendUint16(dst, code)

	return append(dst, reason...)
}

// AppendHeader appends the header of a final, unmasked frame of n payload bytes.
func AppendHeader(dst []byte, op byte, n int) []byte {
	switch {
	case n < length16:
		return append(dst, finBit|op, byte(n))
	case n < 1<<16:
		return append(dst, finBit|op, length16, byte(n>>8), byte(n))
	default:
		return binary.BigEndian.AppendUint64(append(dst, finBit|op, length64), uint64(n))
	}
}

// CloseCode reads the status code of a close frame payload, if it carries one.
func CloseCode(payload []byte) (code uint16, ok bool) {
	if len(payload) < closeCodeSize {
		return 0, false
	}

	return binary.BigEndian.Uint16(payload), true
}

// ValidCloseCode reports whether a peer may put code in a close frame (RFC 6455 §7.4).
func ValidCloseCode(code uint16) bool {
	return code >= 1000 && code <= 1003 ||
		code >= 1007 && code <= 1014 ||
		code >= 3000 && code <= 4999
}
