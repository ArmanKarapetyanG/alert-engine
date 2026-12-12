package mockfeed

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"strconv"

	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/series"
)

const (
	// recordWarnRate is the peak rate, in ticks per second, above which --record gets a warning.
	recordWarnRate   = 20_000
	recordBufferSize = 1 << 20
	recordLineCap    = 256
)

type tickRecord struct {
	symbol int32 // index in the universe
	ts     int64 // Unix seconds
	size   uint8 // bytes of text in use
	text   [series.MaxTextLen]byte
}

// recorder writes one JSON line per canonical tick; send_ns is when its batch was handed to the writers.
type recorder struct {
	file   *os.File
	writer *bufio.Writer
	line   []byte
	err    error // first write error; recording stops there
	log    io.Writer
}

func openRecorder(path string, log io.Writer) (*recorder, error) {
	file, err := os.Create(path)
	if err != nil {
		return nil, err
	}

	return &recorder{
		file:   file,
		writer: bufio.NewWriterSize(file, recordBufferSize),
		line:   make([]byte, 0, recordLineCap),
		log:    log,
	}, nil
}

// write runs in the pump goroutine and keeps the first error instead of stopping the feed.
func (r *recorder) write(names []string, ticks []tickRecord, sendNs int64) {
	if r.err != nil {
		return
	}

	for i := range ticks {
		tick := &ticks[i]
		b := append(r.line[:0], `{"symbol":"`...)
		b = append(b, names[tick.symbol]...)
		b = append(b, `","ts":`...)
		b = strconv.AppendInt(b, tick.ts, 10)
		b = append(b, `,"price":`...)
		b = append(b, tick.text[:tick.size]...)
		b = append(b, `,"send_ns":`...)
		b = strconv.AppendInt(b, sendNs, 10)
		b = append(b, "}\n"...)
		r.line = b
		if _, err := r.writer.Write(b); err != nil {
			r.fail(err)
			return
		}
	}
}

func (r *recorder) fail(err error) {
	r.err = err
	_, _ = fmt.Fprintf(r.log, "feed: --record stopped: %v\n", err)
}

// close must be called after the pump stopped; a nil recorder has nothing to close.
func (r *recorder) close() error {
	if r == nil {
		return nil
	}

	if err := r.writer.Flush(); err != nil && r.err == nil {
		r.err = err
	}
	if err := r.file.Close(); err != nil && r.err == nil {
		r.err = err
	}

	return r.err
}
