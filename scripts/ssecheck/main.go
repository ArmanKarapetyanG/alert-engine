// Command ssecheck reads an event stream the way EventSource does: when the
// stream ends it reconnects with Last-Event-ID. Once a few events have arrived
// it restarts production alertd over SSH, and passes if every reconnect gets
// 200 and no event id is skipped or repeated (PLAN §1.4).
//
//	go run ./scripts/ssecheck <site> [path]    path defaults to /api/stream-test
//
// It needs a stream that emits events by itself, such as /api/stream-test.
package main

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

const (
	restartAfter      = 3
	eventsAfterResume = 3
	maxConnects       = 10
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: ssecheck <site> [path]")
		os.Exit(2)
	}
	site, path := os.Args[1], "/api/stream-test"
	if len(os.Args) > 2 {
		path = os.Args[2]
	}
	t0 := time.Now()
	say := func(format string, args ...any) {
		fmt.Printf("%6.2fs %s\n", time.Since(t0).Seconds(), fmt.Sprintf(format, args...))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	var (
		lastID      uint64
		restartAt   time.Time
		restart     *exec.Cmd
		afterResume int
		ok          = true
	)
	for connects := 0; connects < maxConnects && afterResume < eventsAfterResume && ctx.Err() == nil; connects++ {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+site+path, nil)
		req.Header.Set("Accept", "text/event-stream")
		if lastID > 0 {
			req.Header.Set("Last-Event-ID", strconv.FormatUint(lastID, 10))
		}
		began := time.Now()
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			say("connect error: %v", err)
			time.Sleep(time.Second)
			continue
		}
		say("HTTP %d %s in %.2fs, Last-Event-ID=%d", resp.StatusCode, resp.Proto, time.Since(began).Seconds(), lastID)
		if resp.StatusCode != http.StatusOK {
			say("non-200: a browser EventSource would close here for good")
			ok = false
			resp.Body.Close()
			break
		}
		resumed := !restartAt.IsZero()
		lines := bufio.NewScanner(resp.Body)
		for afterResume < eventsAfterResume && lines.Scan() {
			line := lines.Text()
			if !strings.HasPrefix(line, "id: ") {
				continue
			}
			n, _ := strconv.ParseUint(strings.TrimPrefix(line, "id: "), 10, 64)
			if n != lastID+1 {
				say("id %d  <-- expected %d", n, lastID+1)
				ok = false
			} else {
				say("id %d", n)
			}
			lastID = n
			switch {
			case resumed:
				if afterResume == 0 {
					say("first event after the restart: %.2fs after it began", time.Since(restartAt).Seconds())
				}
				afterResume++
			case restartAt.IsZero() && n >= restartAfter:
				restartAt = time.Now()
				say("restarting alertd on the server")
				restart = exec.Command("ssh", "alert-engine",
					"cd /opt/alert-engine && docker compose -f compose.prod.yaml restart alertd")
				if err := restart.Start(); err != nil {
					say("ssh: %v", err)
					os.Exit(1)
				}
			}
		}
		if afterResume < eventsAfterResume {
			say("stream ended (%v)", lines.Err())
		}
		resp.Body.Close()
	}
	if restart != nil {
		_ = restart.Wait()
	}
	if ok && afterResume >= eventsAfterResume {
		say("PASS")
		return
	}
	say("FAIL")
	os.Exit(1)
}
