// Package controller is the HTTP API of alerts.
package controller

import (
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/ArmanKarapetyanG/alert-engine/app/alert/service"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/httpx"
)

const maxUserIDLen = 128

// Controller serves /users/:user_id/alerts.
type Controller struct {
	service *service.Service
	logger  *slog.Logger
}

type alertJSON struct {
	AlertID     string             `json:"alert_id"`
	RuleID      string             `json:"rule_id"`
	Symbol      string             `json:"symbol"`
	TriggeredAt string             `json:"triggered_at"`
	DetectedAt  string             `json:"detected_at"`
	Values      map[string]float64 `json:"values"`
}

// New returns a controller on service.
func New(service *service.Service, logger *slog.Logger) *Controller {
	return &Controller{service: service, logger: logger}
}

// Register adds the alerts routes to r.
func (c *Controller) Register(r gin.IRouter) {
	r.GET("/users/:user_id/alerts", c.list)
}

func (c *Controller) list(ctx *gin.Context) {
	userID := ctx.Param("user_id")
	if len(userID) > maxUserIDLen {
		httpx.Fail(ctx, http.StatusBadRequest, "user_id: must be at most %d bytes", maxUserIDLen)
		return
	}

	var since time.Time
	if raw := ctx.Query("since"); raw != "" {
		// An unencoded "+" of an offset arrives as a space.
		parsed, err := time.Parse(time.RFC3339Nano, strings.ReplaceAll(raw, " ", "+"))
		if err != nil {
			httpx.Fail(ctx, http.StatusBadRequest, "since: must be RFC 3339, e.g. 2026-12-12T15:00:00Z")
			return
		}
		since = parsed
	}

	limit := service.MaxLimit
	if raw, ok := ctx.GetQuery("limit"); ok {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > service.MaxLimit {
			httpx.Fail(ctx, http.StatusBadRequest, "limit: must be an integer from 1 to %d", service.MaxLimit)
			return
		}
		limit = n
	}

	alerts, err := c.service.List(ctx.Request.Context(), userID, since, limit)
	if err != nil {
		c.logger.ErrorContext(ctx.Request.Context(), "alerts request failed", "user_id", userID, "error", err)
		httpx.Fail(ctx, http.StatusInternalServerError, "internal error")
		return
	}

	out := make([]alertJSON, len(alerts))
	for i, a := range alerts {
		values := a.Values
		if values == nil {
			values = map[string]float64{}
		}
		out[i] = alertJSON{
			AlertID:     strconv.FormatInt(a.ID, 10),
			RuleID:      strconv.FormatInt(a.RuleID, 10),
			Symbol:      a.Symbol,
			TriggeredAt: httpx.FormatTime(a.TriggeredAt),
			DetectedAt:  httpx.FormatTime(a.DetectedAt),
			Values:      values,
		}
	}
	ctx.JSON(http.StatusOK, gin.H{"alerts": out})
}
