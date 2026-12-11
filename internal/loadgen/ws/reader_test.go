package ws

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"testing"
)

// clientFrame builds a client frame the way RFC 6455 §5.2 lays it out: first
// byte b0 as given (FIN, RSV and opcode), shortest length encoding, and the
// payload masked with a fixed key when masked is set.
func clientFrame(b0 byte, payload []byte, masked bool) []byte {
	out := []byte{b0}
	var maskFlag byte
	if masked {
		maskFlag = 0x80
	}
	switch n := len(payload); {
	case n < 126:
		out = append(out, maskFlag|byte(n))
	case n < 1<<16:
		out = append(out, maskFlag|126, byte(n>>8), byte(n))
	default:
		out = binary.BigEndian.AppendUint64(append(out, maskFlag|127), uint64(n))
	}
	if !masked {
		return append(out, payload...)
	}
	key := []byte{0x37, 0xfa, 0x21, 0x3d}
	out = append(out, key...)
	for i, c := range payload {
		out = append(out, c^key[i%4])
	}

	return out
}

func join(frames ...[]byte) []byte { return bytes.Join(frames, nil) }

type got struct {
	op      byte
	payload string
}

func readAll(t *testing.T, input []byte) ([]got, error) {
	t.Helper()
	return readAllWithin(t, input, MaxMessage)
}

func readAllWithin(t *testing.T, input []byte, limit int) ([]got, error) {
	t.Helper()
	r := NewReader(bufio.NewReader(bytes.NewReader(input)), limit)
	var out []got
	for {
		op, p, err := r.Next()
		if err != nil {
			return out, err
		}
		out = append(out, got{op, string(p)})
	}
}

func TestReaderAssemblesMessages(t *testing.T) {
	big := strings.Repeat("z", MaxMessage)
	tests := []struct {
		name  string
		input []byte
		want  []got
	}{
		{"text", clientFrame(finBit|OpText, []byte("hello"), true), []got{{OpText, "hello"}}},
		{"empty", clientFrame(finBit|OpText, nil, true), []got{{OpText, ""}}},
		{"125", clientFrame(finBit|OpText, []byte(big[:125]), true), []got{{OpText, big[:125]}}},
		{"126", clientFrame(finBit|OpText, []byte(big[:126]), true), []got{{OpText, big[:126]}}},
		{"65535", clientFrame(finBit|OpText, []byte(big[:65535]), true), []got{{OpText, big[:65535]}}},
		{"65536 is the limit", clientFrame(finBit|OpText, []byte(big), true), []got{{OpText, big}}},
		{"binary", clientFrame(finBit|OpBinary, []byte{0, 1}, true), []got{{OpBinary, "\x00\x01"}}},
		{"fragments with a ping inside", join(
			clientFrame(OpText, []byte("hel"), true),
			clientFrame(OpContinuation, []byte("l"), true),
			clientFrame(finBit|OpPing, []byte("p"), true),
			clientFrame(finBit|OpContinuation, []byte("o"), true),
			clientFrame(finBit|OpText, []byte("next"), true),
		), []got{{OpPing, "p"}, {OpText, "hello"}, {OpText, "next"}}},
		{"fragments up to the limit", join(
			clientFrame(OpText, []byte(big[:40000]), true),
			clientFrame(finBit|OpContinuation, []byte(big[40000:]), true),
		), []got{{OpText, big}}},
		{"control frames", join(
			clientFrame(finBit|OpPong, []byte("x"), true),
			clientFrame(finBit|OpPing, []byte(big[:125]), true),
			clientFrame(finBit|OpClose, []byte{0x03, 0xe8, 'b', 'y', 'e'}, true),
			clientFrame(finBit|OpClose, nil, true),
		), []got{{OpPong, "x"}, {OpPing, big[:125]}, {OpClose, "\x03\xe8bye"}, {OpClose, ""}}},
		{"UTF-8 text, a character split across fragments", join(
			clientFrame(OpText, []byte("€"[:2]), true),
			clientFrame(finBit|OpContinuation, []byte("€"[2:]+"ü"), true),
		), []got{{OpText, "€ü"}}},
		{"binary is not UTF-8 checked", clientFrame(finBit|OpBinary, []byte{0xff, 0xfe}, true), []got{{OpBinary, "\xff\xfe"}}},
		{"close codes a client may send", join(
			clientFrame(finBit|OpClose, []byte{0x03, 0xe9}, true),             // 1001
			clientFrame(finBit|OpClose, []byte{0x03, 0xf6}, true),             // 1014
			clientFrame(finBit|OpClose, []byte{0x0b, 0xb8, 0xc3, 0xa9}, true), // 3000, "é"
			clientFrame(finBit|OpClose, []byte{0x13, 0x87}, true),             // 4999
		), []got{{OpClose, "\x03\xe9"}, {OpClose, "\x03\xf6"}, {OpClose, "\x0b\xb8é"}, {OpClose, "\x13\x87"}}},
	}
	for _, tt := range tests {
		out, err := readAll(t, tt.input)
		if !errors.Is(err, io.EOF) {
			t.Errorf("%s: ended with %v, want EOF", tt.name, err)
		}
		if len(out) != len(tt.want) {
			t.Errorf("%s: read %d items, want %d", tt.name, len(out), len(tt.want))
			continue
		}
		for i := range out {
			if out[i] != tt.want[i] {
				t.Errorf("%s: item %d = op %#x len %d, want op %#x len %d",
					tt.name, i, out[i].op, len(out[i].payload), tt.want[i].op, len(tt.want[i].payload))
			}
		}
	}
}

func TestReaderRejectsMalformedFrames(t *testing.T) {
	big := bytes.Repeat([]byte("z"), MaxMessage+1)
	oversizedHeaderOnly := clientFrame(finBit|OpText, big, true)[:14] // no payload follows
	topBit := []byte{finBit | OpText, 0x80 | 127, 0x80, 0, 0, 0, 0, 0, 0, 1, 1, 2, 3, 4}
	tests := []struct {
		name  string
		input []byte
		code  uint16
	}{
		{"unmasked text", clientFrame(finBit|OpText, []byte("hi"), false), CloseProtocolError},
		{"unmasked ping", clientFrame(finBit|OpPing, nil, false), CloseProtocolError},
		{"ping longer than 125", clientFrame(finBit|OpPing, big[:126], true), CloseProtocolError},
		{"close longer than 125", clientFrame(finBit|OpClose, big[:200], true), CloseProtocolError},
		{"fragmented ping", clientFrame(OpPing, []byte("p"), true), CloseProtocolError},
		{"fragmented close", clientFrame(OpClose, []byte{3, 232}, true), CloseProtocolError},
		{"close with one byte", clientFrame(finBit|OpClose, []byte{3}, true), CloseProtocolError},
		{"message over 64 KiB", clientFrame(finBit|OpText, big, true), CloseTooBig},
		{"refused before the payload arrives", oversizedHeaderOnly, CloseTooBig},
		{"fragments over 64 KiB", join(
			clientFrame(OpText, big[:40000], true),
			clientFrame(finBit|OpContinuation, big[40000:], true),
		), CloseTooBig},
		{"continuation without a message", clientFrame(finBit|OpContinuation, []byte("x"), true), CloseProtocolError},
		{"text inside a fragmented message", join(
			clientFrame(OpText, []byte("a"), true),
			clientFrame(finBit|OpText, []byte("b"), true),
		), CloseProtocolError},
		{"reserved data opcode", clientFrame(finBit|0x3, nil, true), CloseProtocolError},
		{"reserved control opcode", clientFrame(finBit|0xB, nil, true), CloseProtocolError},
		{"RSV1 without an extension", clientFrame(finBit|0x40|OpText, []byte("x"), true), CloseProtocolError},
		{"64-bit length top bit", topBit, CloseProtocolError},
		{"text that is not UTF-8", clientFrame(finBit|OpText, []byte{0xff, 0xfe}, true), CloseInvalidPayload},
		{"fragmented text that is not UTF-8", join(
			clientFrame(OpText, []byte("ok "), true),
			clientFrame(finBit|OpContinuation, []byte{0xc3}, true), // a lead byte without its tail
		), CloseInvalidPayload},
		{"close reason that is not UTF-8", clientFrame(finBit|OpClose, []byte{0x03, 0xe8, 0xff}, true), CloseInvalidPayload},
		{"close 0", clientFrame(finBit|OpClose, []byte{0, 0}, true), CloseProtocolError},
		{"close 999", clientFrame(finBit|OpClose, []byte{0x03, 0xe7}, true), CloseProtocolError},
		{"close 1004 (reserved)", clientFrame(finBit|OpClose, []byte{0x03, 0xec}, true), CloseProtocolError},
		{"close 1005 (never sent)", clientFrame(finBit|OpClose, []byte{0x03, 0xed}, true), CloseProtocolError},
		{"close 1006 (never sent)", clientFrame(finBit|OpClose, []byte{0x03, 0xee}, true), CloseProtocolError},
		{"close 1015 (never sent)", clientFrame(finBit|OpClose, []byte{0x03, 0xf7}, true), CloseProtocolError},
		{"close 2999 (reserved)", clientFrame(finBit|OpClose, []byte{0x0b, 0xb7}, true), CloseProtocolError},
		{"close 5000", clientFrame(finBit|OpClose, []byte{0x13, 0x88}, true), CloseProtocolError},
	}
	for _, tt := range tests {
		_, err := readAll(t, tt.input)
		var pe *ProtocolError
		if !errors.As(err, &pe) || pe.Code != tt.code {
			t.Errorf("%s: error %v, want close %d", tt.name, err, tt.code)
		}
	}
}

// The limit is the caller's: the feed may raise it to the live feed's 1 MB.
func TestReaderLimit(t *testing.T) {
	const limit = 1 << 20
	big := bytes.Repeat([]byte("z"), limit+1)
	out, err := readAllWithin(t, clientFrame(finBit|OpText, big[:limit], true), limit)
	if !errors.Is(err, io.EOF) || len(out) != 1 || len(out[0].payload) != limit {
		t.Fatalf("a message of exactly %d bytes: %d items, %v", limit, len(out), err)
	}
	_, err = readAllWithin(t, clientFrame(finBit|OpText, big, true), limit)
	var pe *ProtocolError
	if !errors.As(err, &pe) || pe.Code != CloseTooBig || !strings.Contains(pe.Reason, "1048576") {
		t.Fatalf("a message one byte over: %v, want close 1009 naming the limit", err)
	}
}

func TestValidCloseCode(t *testing.T) {
	for code := range uint16(6000) {
		want := code >= 1000 && code <= 1003 || code >= 1007 && code <= 1014 || code >= 3000 && code <= 4999
		if ValidCloseCode(code) != want {
			t.Errorf("ValidCloseCode(%d) = %v", code, !want)
		}
	}
}

func TestReaderTruncatedFrame(t *testing.T) {
	frame := clientFrame(finBit|OpText, []byte("hello"), true)
	_, err := readAll(t, frame[:len(frame)-2])
	var pe *ProtocolError
	if errors.As(err, &pe) || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("truncated frame: %v, want io.ErrUnexpectedEOF", err)
	}
}
