// Package httpx builds the HTTP engine and holds what every controller shares:
// the error shape and the time format.
package httpx

import (
	"fmt"
	"time"

	"github.com/gin-gonic/gin"
)

// Python before 3.11 parses only three or six fractional digits, and the
// organizers' checks are written in Python: the fraction is never trimmed.
const (
	layoutMillis = "2006-01-02T15:04:05.000Z"
	layoutMicros = "2006-01-02T15:04:05.000000Z"
)

// Fail ends the request with the error shape of the API: {"error": "<what to fix>"}.
func Fail(c *gin.Context, status int, format string, args ...any) {
	c.AbortWithStatusJSON(status, gin.H{"error": fmt.Sprintf(format, args...)})
}

// FormatTime renders t as RFC 3339 in UTC with milliseconds, or with
// microseconds when t has them.
func FormatTime(t time.Time) string {
	if t.Nanosecond()%int(time.Millisecond) == 0 {
		return t.UTC().Format(layoutMillis)
	}

	return t.UTC().Format(layoutMicros)
}
