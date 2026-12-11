package rest_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/internal/api/rest"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/logx"
)

const interval = 50 * time.Millisecond

// start runs the handlers behind a real server whose read and write timeouts
// are shorter than the streams the tests read, as in production.
func start(t *testing.T, maxStreams int64, checks map[string]rest.Check) (*rest.Server, *httptest.Server) {
	t.Helper()
	api := rest.New(rest.Config{
		Version:            "test-version",
		HealthTimeout:      time.Second,
		StreamWriteTimeout: time.Second,
		MaxStreams:         maxStreams,
		TestStreamInterval: interval,
	}, logx.Noop(), fstest.MapFS{"index.html": {Data: []byte("<h1>alert engine</h1>")}}, checks)
	server := httptest.NewUnstartedServer(api.Handler())
	server.Config.ReadTimeout = 150 * time.Millisecond
	server.Config.WriteTimeout = 150 * time.Millisecond
	server.Config.RegisterOnShutdown(api.CloseStreams)
	server.Start()
	t.Cleanup(func() {
		api.CloseStreams()
		server.Close()
	})

	return api, server
}

type event struct {
	id   uint64
	name string
	data map[string]any
}

// openStream returns a reader of events; cancel ends the request.
func openStream(t *testing.T, url string, lastEventID string) (*http.Response, func() (event, error), context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if lastEventID != "" {
		req.Header.Set("Last-Event-ID", lastEventID)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		resp.Body.Close()
	})
	lines := bufio.NewScanner(resp.Body)
	next := func() (event, error) {
		var ev event
		for lines.Scan() {
			line := lines.Text()
			switch {
			case line == "" && ev.name != "":
				return ev, nil
			case strings.HasPrefix(line, "id: "):
				ev.id, err = strconv.ParseUint(strings.TrimPrefix(line, "id: "), 10, 64)
				if err != nil {
					return ev, err
				}
			case strings.HasPrefix(line, "event: "):
				ev.name = strings.TrimPrefix(line, "event: ")
			case strings.HasPrefix(line, "data: "):
				if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev.data); err != nil {
					return ev, err
				}
			}
		}
		if err := lines.Err(); err != nil {
			return ev, err
		}

		return ev, io.EOF
	}

	return resp, next, cancel
}

func TestHealthReportsVersionAndChecks(t *testing.T) {
	failing := errors.New("connection refused")
	for _, tc := range []struct {
		name       string
		check      rest.Check
		wantCode   int
		wantStatus string
	}{
		{"healthy", func(context.Context) error { return nil }, http.StatusOK, "ok"},
		{"database down", func(context.Context) error { return failing }, http.StatusServiceUnavailable, "degraded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, server := start(t, 1, map[string]rest.Check{"postgres": tc.check})
			resp, err := http.Get(server.URL + "/api/health")
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			var body struct {
				Status  string            `json:"status"`
				Version string            `json:"version"`
				Checks  map[string]string `json:"checks"`
			}
			if err = json.NewDecoder(resp.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			if resp.StatusCode != tc.wantCode || body.Status != tc.wantStatus || body.Version != "test-version" {
				t.Fatalf("got %d %+v, want %d status %q version test-version", resp.StatusCode, body, tc.wantCode, tc.wantStatus)
			}
			if strings.Contains(body.Checks["postgres"], failing.Error()) {
				t.Fatalf("health leaks the error text: %q", body.Checks["postgres"])
			}
		})
	}
}

func TestStreamResumesWhereTheClientLeftOff(t *testing.T) {
	for _, tc := range []struct {
		name        string
		query       string
		lastEventID string
		wantFirst   uint64
	}{
		{"fresh", "", "", 1},
		{"reopened by the UI", "?after=7", "", 8},
		{"reconnected by EventSource", "?after=7", "41", 42},
		{"garbage header falls back to after", "?after=7", "x", 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, server := start(t, 4, nil)
			resp, next, _ := openStream(t, server.URL+"/api/stream-test"+tc.query, tc.lastEventID)
			if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
				t.Fatalf("content type %q", ct)
			}
			ev, err := next()
			if err != nil {
				t.Fatal(err)
			}
			if ev.id != tc.wantFirst || ev.data["n"] != float64(tc.wantFirst) || ev.data["resumed_from"] != float64(tc.wantFirst-1) {
				t.Fatalf("first event %d %v, want id %d resumed from %d", ev.id, ev.data, tc.wantFirst, tc.wantFirst-1)
			}
		})
	}
}

// The server's ReadTimeout and WriteTimeout are 150 ms; the stream must keep
// delivering, in order, long after both have passed.
func TestStreamOutlivesServerTimeouts(t *testing.T) {
	_, server := start(t, 4, nil)
	_, next, _ := openStream(t, server.URL+"/api/stream-test", "")
	deadline := time.Now().Add(600 * time.Millisecond)
	var last uint64
	for time.Now().Before(deadline) {
		ev, err := next()
		if err != nil {
			t.Fatalf("stream ended after event %d: %v", last, err)
		}
		if ev.id != last+1 {
			t.Fatalf("event %d after %d", ev.id, last)
		}
		last = ev.id
	}
}

// Shutdown must not wait for open streams (SPEC §4.3): they end as soon as it starts.
func TestShutdownEndsOpenStreams(t *testing.T) {
	_, server := start(t, 4, nil)
	_, next, _ := openStream(t, server.URL+"/api/stream-test", "")
	if _, err := next(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	began := time.Now()
	if err := server.Config.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if took := time.Since(began); took > time.Second {
		t.Fatalf("shutdown took %s with an open stream", took)
	}
	for {
		if _, err := next(); err != nil {
			break
		}
	}
}

func TestStreamLimit(t *testing.T) {
	_, server := start(t, 1, nil)
	_, next, _ := openStream(t, server.URL+"/api/stream-test", "")
	if _, err := next(); err != nil {
		t.Fatal(err)
	}
	resp, err := http.Get(server.URL + "/api/stream-test")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("second stream got %d, want 503", resp.StatusCode)
	}
}

func TestStaticUIAndSecurityHeaders(t *testing.T) {
	_, server := start(t, 1, nil)
	resp, err := http.Get(server.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "alert engine") {
		t.Fatalf("index: %d %q", resp.StatusCode, body)
	}
	for header, want := range map[string]string{
		"X-Content-Type-Options":  "nosniff",
		"Content-Security-Policy": "default-src 'self'; frame-ancestors 'none'",
		"Cache-Control":           "no-cache",
	} {
		if got := resp.Header.Get(header); got != want {
			t.Errorf("%s = %q, want %q", header, got, want)
		}
	}
}
