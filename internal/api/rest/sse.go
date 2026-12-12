package rest

import (
	"net/http"
	"strconv"
	"time"
)

// retryField makes EventSource reconnect one second after a stream breaks.
const retryField = "retry: 1000\n\n"

type eventStream struct {
	writer       http.ResponseWriter
	controller   *http.ResponseController
	writeTimeout time.Duration
	buffer       []byte
}

// openStream sets a deadline per write: the server's WriteTimeout would cut the stream.
func openStream(w http.ResponseWriter, writeTimeout time.Duration) (*eventStream, error) {
	controller := http.NewResponseController(w)

	header := w.Header()
	header.Set("Content-Type", "text/event-stream")
	header.Set("Cache-Control", "no-cache")
	header.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	stream := &eventStream{writer: w, controller: controller, writeTimeout: writeTimeout}

	return stream, stream.write([]byte(retryField))
}

// event needs name and data without line breaks: one would end the field.
func (e *eventStream) event(id uint64, name string, data []byte) error {
	e.buffer = append(e.buffer[:0], "id: "...)
	e.buffer = strconv.AppendUint(e.buffer, id, 10)
	e.buffer = append(e.buffer, "\nevent: "...)
	e.buffer = append(e.buffer, name...)
	e.buffer = append(e.buffer, "\ndata: "...)
	e.buffer = append(e.buffer, data...)
	e.buffer = append(e.buffer, "\n\n"...)

	return e.write(e.buffer)
}

func (e *eventStream) write(p []byte) error {
	if err := e.controller.SetWriteDeadline(time.Now().Add(e.writeTimeout)); err != nil {
		return err
	}
	if _, err := e.writer.Write(p); err != nil {
		return err
	}

	return e.controller.Flush()
}

// resumePoint reads Last-Event-ID (EventSource reconnects), else the after parameter (the UI reopens).
func resumePoint(r *http.Request) uint64 {
	for _, value := range []string{r.Header.Get("Last-Event-ID"), r.URL.Query().Get("after")} {
		if n, err := strconv.ParseUint(value, 10, 64); err == nil {
			return n
		}
	}

	return 0
}
