// Package controller serves POST /eval/ticks: reference ticks that take the same path as the feed.
package controller

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/ArmanKarapetyanG/alert-engine/app/market"
	"github.com/ArmanKarapetyanG/alert-engine/app/stream/service"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/httpx"
)

const (
	maxBody  = 16 << 20
	maxTicks = 100000
)

// Submitter applies a strict tick batch and returns once its alerts are stored.
type Submitter interface {
	Submit(ctx context.Context, ticks []market.Tick) error
}

// Controller handles eval ticks.
type Controller struct {
	ticks  Submitter
	token  string
	logger *slog.Logger
}

// New returns the controller; an empty token rejects every request.
func New(ticks Submitter, token string, logger *slog.Logger) *Controller {
	return &Controller{ticks: ticks, token: token, logger: logger}
}

// Register adds POST /eval/ticks to the router.
func (c *Controller) Register(r gin.IRouter) {
	r.POST("/eval/ticks", c.post)
}

func (c *Controller) post(ctx *gin.Context) {
	got := []byte(ctx.GetHeader("Authorization"))
	want := []byte("Bearer " + c.token)
	if c.token == "" || subtle.ConstantTimeCompare(got, want) != 1 {
		httpx.Fail(ctx, http.StatusUnauthorized, "send the header \"Authorization: Bearer TOKEN\" with the eval token you were given")
		return
	}

	body, err := io.ReadAll(http.MaxBytesReader(ctx.Writer, ctx.Request.Body, maxBody))
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		httpx.Fail(ctx, http.StatusBadRequest, "body exceeds %d MiB: send fewer ticks per request", maxBody>>20)
		return
	}
	if err != nil {
		httpx.Fail(ctx, http.StatusBadRequest, "body could not be read: %v", err)
		return
	}

	var request struct {
		Ticks json.RawMessage `json:"ticks"`
	}
	if err := json.Unmarshal(body, &request); err != nil {
		httpx.Fail(ctx, http.StatusBadRequest, "body is not a valid JSON object: %v; send {\"ticks\": [...]}", err)
		return
	}
	var raws []json.RawMessage
	if len(request.Ticks) == 0 || string(request.Ticks) == "null" {
		httpx.Fail(ctx, http.StatusBadRequest, "ticks is required: send {\"ticks\": [{\"symbol\": \"EVAL:A\", \"price\": 1.0849, \"timestamp\": \"2026-12-12T15:00:00.120Z\"}]}")
		return
	}
	if err := json.Unmarshal(request.Ticks, &raws); err != nil {
		httpx.Fail(ctx, http.StatusBadRequest, "ticks must be an array of {\"symbol\", \"price\", \"timestamp\"} objects")
		return
	}
	if len(raws) > maxTicks {
		httpx.Fail(ctx, http.StatusBadRequest, "ticks has %d items: send at most %d per request", len(raws), maxTicks)
		return
	}

	ticks := make([]market.Tick, len(raws))
	for i, raw := range raws {
		var fields struct {
			Symbol    json.RawMessage `json:"symbol"`
			Price     json.RawMessage `json:"price"`
			Timestamp json.RawMessage `json:"timestamp"`
		}
		if err := json.Unmarshal(raw, &fields); err != nil || raw[0] != '{' {
			httpx.Fail(ctx, http.StatusBadRequest, "ticks[%d] must be an object with symbol, price and timestamp", i)
			return
		}
		if json.Unmarshal(fields.Symbol, &ticks[i].Symbol) != nil || ticks[i].Symbol == "" {
			httpx.Fail(ctx, http.StatusBadRequest, "ticks[%d].symbol is required: a non-empty string such as \"EVAL:A\"", i)
			return
		}
		if len(fields.Price) == 0 || string(fields.Price) == "null" || json.Unmarshal(fields.Price, &ticks[i].Price) != nil {
			httpx.Fail(ctx, http.StatusBadRequest, "ticks[%d].price is required: a JSON number such as 1.0849", i)
			return
		}
		var stamp string
		parsed, err := time.Time{}, json.Unmarshal(fields.Timestamp, &stamp)
		if err == nil {
			parsed, err = time.Parse(time.RFC3339Nano, stamp)
		}
		if err != nil {
			httpx.Fail(ctx, http.StatusBadRequest, "ticks[%d].timestamp is required: an RFC 3339 string such as \"2026-12-12T15:00:00.120Z\"", i)
			return
		}
		ticks[i].Time = parsed.UTC()
	}

	err = c.ticks.Submit(context.WithoutCancel(ctx.Request.Context()), ticks)
	var tickErr *service.TickError
	if errors.As(err, &tickErr) {
		httpx.Fail(ctx, http.StatusBadRequest, "%s", tickErr.Error())
		return
	}
	if err != nil {
		c.logger.Error("eval ticks were not applied", "ticks", len(ticks), "error", err)
		httpx.Fail(ctx, http.StatusInternalServerError, "ticks were not applied: storage is unavailable, retry")
		return
	}

	ctx.JSON(http.StatusOK, gin.H{"accepted": len(ticks)})
}
