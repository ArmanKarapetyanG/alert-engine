package httpx

import (
	_ "embed"
	"net/http"

	"github.com/gin-gonic/gin"
)

//go:embed openapi.json
var openAPIDocument []byte

// OpenAPI registers GET /openapi.json: the hand-written description of the
// endpoints and the rule schema for people and AI agents.
func OpenAPI(engine *gin.Engine) {
	engine.GET("/openapi.json", func(c *gin.Context) {
		c.Header("Cache-Control", "no-cache")
		c.Data(http.StatusOK, "application/json", openAPIDocument)
	})
}
