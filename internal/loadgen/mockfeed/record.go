package mockfeed

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"strconv"

	"github.com/ArmanKarapetyanG/alert-engine/internal/loadgen/series"
)

// recordWarnRate is the peak rate above which --record gets a warning: a
// line per tick then means megabytes per second and a pump that waits on
// the disk.
const recordWarnRate = 20_000

// recTick is a canonical tick waiting for its batch to be flushed.
type recTick struct {
	sym  int32
	ts   int64
	n    uint8
	text [series.MaxText]byte
}

// recorder writes --record: one JSON line per canonical tick, for runs that
// need tick times (windows, cooldown, send-to-alert latency). send_ns is when
// the tick's batch was handed to the connections' writers; a writer flushes
// at once, microseconds later, unless its client has fallen behind. Waiting
// for the flush itself would tie the pump to the slowest socket again.
type recorder struct {
	file *os.File
	w    *bufio.Writer // 1 MiB
	line []byte        // reused for each line
	err  error         // first write error; recording stops there
	log  io.Writer
}

func openRecorder(path string, log io.Writer) (*recorder, error) {
	file, err := os.Create(path)
	if err != nil {
		return nil, err
	}

	return &recorder{file: file, w: bufio.NewWriterSize(file, 1<<20), line: make([]byte, 0, 256), log: log}, nil
}

// write appends the batch's ticks. It runs in the pump goroutine and keeps
// the first error instead of stopping the feed.
func (r *recorder) write(names []string, ticks []recTick, sendNs int64) {
	if r.err != nil {
		return
	}
	for i := range ticks {
		t := &ticks[i]
		b := append(r.line[:0], `{"symbol":"`...)
		b = append(b, names[t.sym]...)
		b = append(b, `","ts":`...)
		b = strconv.AppendInt(b, t.ts, 10)
		b = append(b, `,"price":`...)
		b = append(b, t.text[:t.n]...)
		b = append(b, `,"send_ns":`...)
		b = strconv.AppendInt(b, sendNs, 10)
		b = append(b, "}\n"...)
		r.line = b
		if _, err := r.w.Write(b); err != nil {
			r.fail(err)
			return
		}
	}
}

func (r *recorder) fail(err error) {
	r.err = err
	fmt.Fprintf(r.log, "feed: --record stopped: %v\n", err)
}

// close flushes and closes the file; it is called after the pump stopped.
func (r *recorder) close() error {
	if r == nil {
		return nil
	}
	if err := r.w.Flush(); err != nil && r.err == nil {
		r.err = err
	}
	if err := r.file.Close(); err != nil && r.err == nil {
		r.err = err
	}

	return r.err
}
