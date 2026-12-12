// Package controller is the HTTP API of daily backtests.
package controller

import (
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/ArmanKarapetyanG/alert-engine/app/daily/service"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/httpx"
)

const defaultDays = 30

// Controller serves /users/:user_id/rules/:rule_id/backtest.
type Controller struct {
	service *service.Service
	logger  *slog.Logger
}

type alertJSON struct {
	Symbol      string             `json:"symbol"`
	TriggeredAt string             `json:"triggered_at"`
	Values      map[string]float64 `json:"values"`
}

type backtestJSON struct {
	Alerts   []alertJSON `json:"alerts"`
	Warnings []string    `json:"warnings,omitempty"`
}

// New returns a controller on service.
func New(service *service.Service, logger *slog.Logger) *Controller {
	return &Controller{service: service, logger: logger}
}

// Register adds the backtest route to r.
func (c *Controller) Register(r gin.IRouter) {
	r.GET("/users/:user_id/rules/:rule_id/backtest", c.backtest)
}

func (c *Controller) backtest(ctx *gin.Context) {
	days := defaultDays
	if raw, ok := ctx.GetQuery("days"); ok {
		n, err := strconv.Atoi(raw)
		if err != nil {
			httpx.Fail(ctx, http.StatusBadRequest, "days: must be a whole number of trading days, for example 30")
			return
		}
		days = n
	}

	rawID := ctx.Param("rule_id")
	id, err := strconv.ParseInt(rawID, 10, 64)
	var result service.Result
	if err == nil {
		result, err = c.service.Backtest(ctx.Request.Context(), ctx.Param("user_id"), id, days)
	} else {
		err = rule.ErrNotFound
	}

	var invalid *rule.InvalidError
	switch {
	case errors.Is(err, rule.ErrNotFound):
		httpx.Fail(ctx, http.StatusNotFound, "rule %s not found", rawID)
		return
	case errors.As(err, &invalid):
		httpx.Fail(ctx, http.StatusBadRequest, "%s", invalid.Reason)
		return
	case errors.Is(err, service.ErrMarket):
		c.logger.Warn("backtest", "rule_id", id, "error", err)
		httpx.Fail(ctx, http.StatusBadGateway, "%v", err)
		return
	case err != nil:
		c.logger.Error("backtest", "rule_id", id, "error", err)
		httpx.Fail(ctx, http.StatusBadGateway, "backtest failed: try again later")
		return
	}

	out := backtestJSON{Alerts: make([]alertJSON, len(result.Firings)), Warnings: result.Warnings}
	for i, f := range result.Firings {
		out.Alerts[i] = alertJSON{Symbol: f.Symbol, TriggeredAt: f.Date.UTC().Format(time.DateOnly), Values: f.Values}
	}
	ctx.JSON(http.StatusOK, out)
}
