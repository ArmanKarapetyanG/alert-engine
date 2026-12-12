// Package service is the only Twelve Data REST client: every call takes a credit
// from the engine's per-minute budget, and responses are cached and shared.
package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const (
	requestTimeout = 20 * time.Second
	maxBodyBytes   = 32 << 20
	// missingTTL keeps an unknown symbol or missing data from burning a credit on every rule check.
	missingTTL = time.Hour
)

var (
	requests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "alertd_td_requests_total",
		Help: "Twelve Data REST requests sent, by endpoint kind and result.",
	}, []string{"endpoint", "result"})
	creditWaits = promauto.NewCounter(prometheus.CounterOpts{
		Name: "alertd_td_credit_waits_total",
		Help: "Times a request waited for the next minute's credits.",
	})
	cacheHits = promauto.NewCounter(prometheus.CounterOpts{
		Name: "alertd_td_cache_hits_total",
		Help: "Twelve Data requests answered from the cache.",
	})
)

// Config locates the API and sets the credit budget.
type Config struct {
	BaseURL          string // https://api.twelvedata.com
	APIKey           string
	CreditsPerMinute int // 610 on the organizers' key
}

// APIError is an error answered by Twelve Data: a body with "status":"error" or an HTTP error status.
type APIError struct {
	Code    int
	Message string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("twelve data: %d %s", e.Code, e.Message)
}

// NotFound reports that the API has no such symbol or no such data for it.
func (e *APIError) NotFound() bool {
	return e.Code == http.StatusBadRequest || e.Code == http.StatusNotFound
}

// Client is the Twelve Data REST client. It is safe for concurrent use.
type Client struct {
	cfg    Config
	logger *slog.Logger
	http   *http.Client
	budget *budget
	now    func() time.Time
	// background requests leave the budget's reserve to interactive ones (see Background).
	background bool
	*responses
}

// responses is what every view of a client shares: the cache and the requests in flight.
type responses struct {
	mu       sync.Mutex
	cache    *lru
	inflight map[string]*call // one entry per distinct request being sent, so bounded by the callers
}

type call struct {
	done  chan struct{}
	value any
	err   error
	held  atomic.Bool // a background request that waits for a credit, not yet sent
}

// parseFunc turns a successful body into the cached value and the time it stops being valid.
type parseFunc func(body []byte) (any, time.Time, error)

// New builds a client; no request is sent until a method is called.
func New(cfg Config, logger *slog.Logger) *Client {
	return &Client{
		cfg:       cfg,
		logger:    logger,
		http:      &http.Client{Timeout: requestTimeout},
		budget:    newBudget(cfg.CreditsPerMinute),
		now:       time.Now,
		responses: &responses{cache: newLRU(), inflight: make(map[string]*call)},
	}
}

// Background returns a view of the client for work no one waits on: it shares
// the cache, the requests in flight and the budget, but spends credits only
// while the budget's reserve stays free, so a backtest is never starved by it.
func (c *Client) Background() *Client {
	view := *c
	view.background = true
	return &view
}

// Raw performs one GET and returns the response body; the probe command uses it.
func (c *Client) Raw(ctx context.Context, path string, query url.Values) (json.RawMessage, error) {
	value, err := c.get(ctx, "raw", path, query, func(body []byte) (any, time.Time, error) {
		return json.RawMessage(body), time.Time{}, nil
	})
	if err != nil {
		return nil, err
	}
	return value.(json.RawMessage), nil
}

// get is the one request path: cache, in-flight sharing, credit budget, HTTP GET, error decoding.
// kind labels the metrics with a bounded set of values.
func (c *Client) get(ctx context.Context, kind, path string, query url.Values, parse parseFunc) (any, error) {
	if c.cfg.APIKey == "" {
		return nil, errors.New("twelve data: TD_API_KEY is not set")
	}
	key := path + "?" + query.Encode()

	var own *call
	for own == nil {
		c.mu.Lock()
		if e, ok := c.cache.get(key, c.now()); ok {
			c.mu.Unlock()
			cacheHits.Inc()
			return e.value, e.err
		}
		shared, ok := c.inflight[key]
		// A backtest right after a rule is created asks for what the daily worker is
		// already fetching. It shares a request that is on the wire, but does not
		// queue behind one that still waits for the reserve to be free: it sends
		// its own, for one credit more, and later callers share that one.
		if ok && shared.held.Load() && !c.background {
			ok = false
		}
		if !ok {
			own = &call{done: make(chan struct{})}
			c.inflight[key] = own
		}
		c.mu.Unlock()
		if !ok {
			break
		}

		select {
		case <-shared.done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		// The caller that was sending the request went away: this one takes over.
		if errors.Is(shared.err, context.Canceled) || errors.Is(shared.err, context.DeadlineExceeded) {
			continue
		}
		return shared.value, shared.err
	}

	var expires time.Time
	var body []byte
	for {
		own.held.Store(c.background)
		own.err = c.budget.take(ctx, c.background)
		own.held.Store(false)
		if own.err != nil {
			break
		}
		body, own.err = c.send(ctx, path, query)
		var apiErr *APIError
		if errors.As(own.err, &apiErr) && apiErr.Code == http.StatusTooManyRequests {
			requests.WithLabelValues(kind, "429").Inc()
			c.budget.exhaust()
			c.logger.Warn("twelve data credits ran out for this minute", "endpoint", path, "message", apiErr.Message)
			continue
		}
		break
	}

	var apiErr *APIError
	switch {
	case own.err == nil:
		requests.WithLabelValues(kind, "ok").Inc()
		own.value, expires, own.err = parse(body)
	case errors.As(own.err, &apiErr):
		requests.WithLabelValues(kind, "error").Inc()
		if apiErr.NotFound() {
			expires = c.now().Add(missingTTL)
		}
	}

	c.mu.Lock()
	if c.inflight[key] == own {
		delete(c.inflight, key)
	}
	if c.now().Before(expires) {
		c.cache.put(&entry{key: key, value: own.value, err: own.err, expires: expires})
	}
	c.mu.Unlock()
	close(own.done)

	return own.value, own.err
}

// send performs one GET and decodes an error answer into *APIError.
func (c *Client) send(ctx context.Context, path string, query url.Values) ([]byte, error) {
	target := strings.TrimSuffix(c.cfg.BaseURL, "/") + path + "?" + query.Encode()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, fmt.Errorf("twelve data: build request: %w", err)
	}
	request.Header.Set("Authorization", "apikey "+c.cfg.APIKey)

	response, err := c.http.Do(request)
	if err != nil {
		return nil, fmt.Errorf("twelve data: GET %s: %w", path, err)
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(response.Body, maxBodyBytes))
	if err != nil {
		return nil, fmt.Errorf("twelve data: read %s: %w", path, err)
	}

	var status struct {
		Status  string `json:"status"`
		Code    int    `json:"code"`
		Message string `json:"message"`
	}
	_ = json.Unmarshal(body, &status) // a body that is not an object is not an error body
	if status.Status == "error" {
		c.logger.Debug("twelve data error answer", "endpoint", path, "http_status", response.StatusCode, "body", string(body))
		if status.Code == 0 {
			status.Code = response.StatusCode
		}
		return nil, &APIError{Code: status.Code, Message: status.Message}
	}
	if response.StatusCode >= http.StatusBadRequest {
		return nil, &APIError{Code: response.StatusCode, Message: http.StatusText(response.StatusCode)}
	}

	return body, nil
}
