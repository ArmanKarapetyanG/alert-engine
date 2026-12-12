package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// fundamentalsTTL: fundamentals change with a report, a few times a year.
const fundamentalsTTL = 12 * time.Hour

var endpointPattern = regexp.MustCompile(`^[a-z_]+$`)

// Field returns the current value at a fundamentals path such as "earnings.earnings.0.surprise_prc";
// false when the path does not exist for the symbol.
func (c *Client) Field(ctx context.Context, symbol, path string) (float64, bool, error) {
	segments := strings.Split(path, ".")
	endpoint := segments[0]
	if !endpointPattern.MatchString(endpoint) {
		return 0, false, nil
	}

	// The response is cached as text and decoded per lookup: decoded, it takes several times the memory.
	raw, err := c.get(ctx, "fundamentals", "/"+endpoint, url.Values{"symbol": {symbol}},
		func(body []byte) (any, time.Time, error) {
			if !json.Valid(body) {
				return nil, time.Time{}, fmt.Errorf("twelve data: decode /%s: the response is not JSON", endpoint)
			}
			return json.RawMessage(body), c.now().Add(fundamentalsTTL), nil
		})
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.NotFound() {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}

	var doc any
	if err := json.Unmarshal(raw.(json.RawMessage), &doc); err != nil {
		return 0, false, fmt.Errorf("twelve data: decode /%s: %w", endpoint, err)
	}
	v, ok := resolve(doc, endpoint, segments[1:])
	return v, ok, nil
}

// resolve follows path in a decoded response: a number segment indexes an array,
// any other segment is an object key. When the first segment is not a key of the
// response, it is looked up under the endpoint's own key, because the task writes
// statistics.valuations_metrics.trailing_pe for {"statistics": {"valuations_metrics": ...}}.
func resolve(doc any, endpoint string, path []string) (float64, bool) {
	if obj, ok := doc.(map[string]any); ok && len(path) > 0 {
		if _, found := obj[path[0]]; !found {
			switch inner := obj[endpoint].(type) {
			case map[string]any, []any:
				doc = inner
			}
		}
	}

	for _, segment := range path {
		switch node := doc.(type) {
		case map[string]any:
			next, ok := node[segment]
			if !ok {
				return 0, false
			}
			doc = next
		case []any:
			i, err := strconv.Atoi(segment)
			if err != nil || i < 0 || i >= len(node) {
				return 0, false
			}
			doc = node[i]
		default:
			return 0, false
		}
	}

	switch leaf := doc.(type) {
	case float64:
		return leaf, true
	case string:
		f, err := strconv.ParseFloat(leaf, 64)
		return f, err == nil && !math.IsInf(f, 0) && !math.IsNaN(f)
	}
	return 0, false
}
