package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"time"

	"github.com/ArmanKarapetyanG/alert-engine/app/market"
)

const (
	// newsTTL is how stale a symbol's news may be: a symbol with news rules costs one credit per newsTTL.
	newsTTL = 5 * time.Minute
	// newsItems is how many of the latest press releases a request asks for.
	newsItems = 10
)

// News returns the latest press releases of a symbol, newest first; none when the API has no news for it.
func (c *Client) News(ctx context.Context, symbol string) ([]market.NewsItem, error) {
	query := url.Values{"symbol": {symbol}, "outputsize": {strconv.Itoa(newsItems)}}
	value, err := c.get(ctx, "news", "/press_releases", query, func(body []byte) (any, time.Time, error) {
		var response struct {
			PressReleases []struct {
				ID       string    `json:"id"`
				Datetime time.Time `json:"datetime"`
				Title    string    `json:"title"`
			} `json:"press_releases"`
		}
		if err := json.Unmarshal(body, &response); err != nil {
			return nil, time.Time{}, fmt.Errorf("twelve data: decode /press_releases: %w", err)
		}

		items := make([]market.NewsItem, 0, len(response.PressReleases))
		for _, p := range response.PressReleases {
			items = append(items, market.NewsItem{ID: p.ID, Time: p.Datetime, Title: p.Title})
		}
		return items, c.now().Add(newsTTL), nil
	})
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.NotFound() {
		return []market.NewsItem{}, nil
	}
	if err != nil {
		return nil, err
	}

	return value.([]market.NewsItem), nil
}
