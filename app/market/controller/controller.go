// Package controller serves what the market feed reports about itself.
package controller

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/ArmanKarapetyanG/alert-engine/app/market/worker"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/httpx"
)

type feedBody struct {
	Connected  bool     `json:"connected"`
	Subscribed int      `json:"subscribed"`
	Rejected   []string `json:"rejected"`
	LastTickAt *string  `json:"last_tick_at"`
}

// Controller answers GET /api/feed.
type Controller struct {
	status func() worker.Status
}

// New returns a controller; status is nil when the feed is off.
func New(status func() worker.Status) *Controller {
	return &Controller{status: status}
}

// Register adds the route.
func (c *Controller) Register(r gin.IRouter) {
	r.GET("/api/feed", c.feed)
}

func (c *Controller) feed(ctx *gin.Context) {
	body := feedBody{Rejected: []string{}}
	if c.status != nil {
		status := c.status()
		body.Connected, body.Subscribed = status.Connected, status.Subscribed
		if status.Rejected != nil {
			body.Rejected = status.Rejected
		}
		if !status.LastTick.IsZero() {
			at := httpx.FormatTime(status.LastTick)
			body.LastTickAt = &at
		}
	}

	ctx.Header("Cache-Control", "no-store")
	ctx.JSON(http.StatusOK, body)
}
