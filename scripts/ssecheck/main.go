// Command ssecheck follows an event stream as EventSource does, restarts
// production alertd over SSH, and passes if every reconnect gets 200 and no
// event id is skipped or repeated (PLAN §1.4).
package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

const (
	defaultPath = "/api/stream-test"

	restartAfter      = 3
	eventsAfterResume = 3
	maxConnects       = 10

	checkTimeout   = 90 * time.Second
	reconnectDelay = time.Second

	sshHost        = "alert-engine"
	restartCommand = "cd /opt/alert-engine && docker compose -f compose.prod.yaml restart alertd"
)

const (
	exitOK      = 0
	exitFailure = 1
	exitUsage   = 2
)

type check struct {
	url     string
	started time.Time

	lastID      uint64
	afterResume int // events received on connections opened after the restart
	failed      bool
	restartAt   time.Time // zero until the restart is requested
	restart     *exec.Cmd // nil until the restart is requested
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: ssecheck <site> [path]")
		os.Exit(exitUsage)
	}
	site, path := os.Args[1], defaultPath
	if len(os.Args) > 2 {
		path = os.Args[2]
	}
	os.Exit(run("https://" + site + path))
}

func run(url string) int {
	c := &check{url: url, started: time.Now()}
	ctx, cancel := context.WithTimeout(context.Background(), checkTimeout)
	defer cancel()

	if err := c.followStream(ctx); err != nil {
		c.say("%v", err)
		return exitFailure
	}
	c.waitForRestart()
	if c.failed || c.afterResume < eventsAfterResume {
		c.say("FAIL")
		return exitFailure
	}
	c.say("PASS")

	return exitOK
}

// followStream fails only if the restart cannot be started.
func (c *check) followStream(ctx context.Context) error {
	for connects := 0; connects < maxConnects && c.afterResume < eventsAfterResume && ctx.Err() == nil; connects++ {
		response, err := c.connect(ctx)
		if err != nil {
			c.say("connect error: %v", err)
			time.Sleep(reconnectDelay)

			continue
		}
		if response.StatusCode != http.StatusOK {
			c.say("non-200: a browser EventSource would close here for good")
			c.failed = true
			response.Body.Close()

			return nil
		}
		err = c.readEvents(response.Body)
		response.Body.Close()
		if err != nil {
			return err
		}
	}

	return nil
}

func (c *check) connect(ctx context.Context) (*http.Response, error) {
	request, _ := http.NewRequestWithContext(ctx, http.MethodGet, c.url, nil)
	request.Header.Set("Accept", "text/event-stream")
	if c.lastID > 0 {
		request.Header.Set("Last-Event-ID", strconv.FormatUint(c.lastID, 10))
	}
	began := time.Now()
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return nil, err
	}
	c.say("HTTP %d %s in %.2fs, Last-Event-ID=%d", response.StatusCode, response.Proto, time.Since(began).Seconds(), c.lastID)

	return response, nil
}

// readEvents counts events as after the restart only on a connection opened after its request.
func (c *check) readEvents(body io.Reader) error {
	resumed := !c.restartAt.IsZero()
	lines := bufio.NewScanner(body)
	for c.afterResume < eventsAfterResume && lines.Scan() {
		field, found := strings.CutPrefix(lines.Text(), "id: ")
		if !found {
			continue
		}
		// An id that does not parse is reported as out of order.
		id, _ := strconv.ParseUint(field, 10, 64)
		if err := c.handleEvent(id, resumed); err != nil {
			return err
		}
	}
	if c.afterResume < eventsAfterResume {
		c.say("stream ended (%v)", lines.Err())
	}

	return nil
}

func (c *check) handleEvent(id uint64, resumed bool) error {
	c.checkOrder(id)
	switch {
	case resumed:
		c.countAfterResume()
	case c.restartAt.IsZero() && id >= restartAfter:
		return c.requestRestart()
	}

	return nil
}

func (c *check) checkOrder(id uint64) {
	expected := c.lastID + 1
	c.lastID = id
	if id == expected {
		c.say("id %d", id)
		return
	}
	c.say("id %d  <-- expected %d", id, expected)
	c.failed = true
}

func (c *check) countAfterResume() {
	if c.afterResume == 0 {
		c.say("first event after the restart: %.2fs after it began", time.Since(c.restartAt).Seconds())
	}
	c.afterResume++
}

// requestRestart does not wait: the stream is expected to break while the restart runs.
func (c *check) requestRestart() error {
	c.restartAt = time.Now()
	c.say("restarting alertd on the server")
	c.restart = exec.Command("ssh", sshHost, restartCommand)
	if err := c.restart.Start(); err != nil {
		return fmt.Errorf("ssh: %w", err)
	}

	return nil
}

// waitForRestart ignores the exit status: the verdict is what the stream did.
func (c *check) waitForRestart() {
	if c.restart != nil {
		_ = c.restart.Wait()
	}
}

func (c *check) say(format string, args ...any) {
	fmt.Printf("%6.2fs %s\n", time.Since(c.started).Seconds(), fmt.Sprintf(format, args...))
}
