// Package controller is the HTTP API of rules.
package controller

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"

	"github.com/ArmanKarapetyanG/alert-engine/app/rule"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule/condition"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule/service"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/httpx"
)

// Bounds of a request (docs/DESIGN.md "Bounds").
const (
	maxBodyBytes  = 1 << 20
	maxUserIDLen  = 128
	userIDTooLong = "user_id: must be at most 128 bytes"
)

// Controller serves /users/:user_id/rules.
type Controller struct {
	service *service.Service
	logger  *slog.Logger
}

type ruleJSON struct {
	RuleID    string               `json:"rule_id"`
	Name      string               `json:"name"`
	Symbols   []string             `json:"symbols"`
	Condition *condition.Condition `json:"condition"`
}

// New returns a controller on service.
func New(service *service.Service, logger *slog.Logger) *Controller {
	return &Controller{service: service, logger: logger}
}

// Register adds the rules routes to r.
func (c *Controller) Register(r gin.IRouter) {
	r.POST("/users/:user_id/rules", c.create)
	r.GET("/users/:user_id/rules", c.list)
	r.DELETE("/users/:user_id/rules/:rule_id", c.delete)
}

func (c *Controller) create(ctx *gin.Context) {
	userID := ctx.Param("user_id")
	if len(userID) > maxUserIDLen {
		httpx.Fail(ctx, http.StatusBadRequest, userIDTooLong)
		return
	}

	body, err := io.ReadAll(http.MaxBytesReader(ctx.Writer, ctx.Request.Body, maxBodyBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			httpx.Fail(ctx, http.StatusBadRequest, "body: must be at most %d bytes", maxBodyBytes)
			return
		}
		httpx.Fail(ctx, http.StatusBadRequest, "body: could not be read: %v", err)
		return
	}

	created, err := c.service.Create(ctx.Request.Context(), userID, body)
	if err != nil {
		c.fail(ctx, err)
		return
	}

	ctx.JSON(http.StatusCreated, gin.H{"rule_id": strconv.FormatInt(created.ID, 10)})
}

func (c *Controller) list(ctx *gin.Context) {
	userID := ctx.Param("user_id")
	if len(userID) > maxUserIDLen {
		httpx.Fail(ctx, http.StatusBadRequest, userIDTooLong)
		return
	}

	rules, err := c.service.List(ctx.Request.Context(), userID)
	if err != nil {
		c.fail(ctx, err)
		return
	}

	out := make([]ruleJSON, len(rules))
	for i, r := range rules {
		out[i] = ruleJSON{RuleID: strconv.FormatInt(r.ID, 10), Name: r.Name, Symbols: r.Symbols, Condition: r.Condition}
	}
	ctx.JSON(http.StatusOK, gin.H{"rules": out})
}

func (c *Controller) delete(ctx *gin.Context) {
	userID := ctx.Param("user_id")
	if len(userID) > maxUserIDLen {
		httpx.Fail(ctx, http.StatusBadRequest, userIDTooLong)
		return
	}

	raw := ctx.Param("rule_id")
	id, err := strconv.ParseInt(raw, 10, 64)
	if err == nil {
		err = c.service.Delete(ctx.Request.Context(), userID, id)
	} else {
		err = rule.ErrNotFound
	}
	if errors.Is(err, rule.ErrNotFound) {
		httpx.Fail(ctx, http.StatusNotFound, "rule %s not found", raw)
		return
	}
	if err != nil {
		c.fail(ctx, err)
		return
	}

	ctx.Status(http.StatusNoContent)
}

func (c *Controller) fail(ctx *gin.Context, err error) {
	var invalid *rule.InvalidError
	if errors.As(err, &invalid) {
		httpx.Fail(ctx, http.StatusBadRequest, "%s", invalid.Reason)
		return
	}

	c.logger.ErrorContext(ctx.Request.Context(), "rules request failed", "path", ctx.FullPath(), "error", err)
	httpx.Fail(ctx, http.StatusInternalServerError, "internal error")
}
