package controller

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/ArmanKarapetyanG/alert-engine/app/market"
	"github.com/ArmanKarapetyanG/alert-engine/app/stream/service"
)

// fakeTicks counts the ticks it was asked to apply and fails like the engine does.
type fakeTicks struct {
	err     error
	applied int
}

func (f *fakeTicks) Submit(_ context.Context, ticks []market.Tick) error {
	if f.err != nil {
		return f.err
	}
	f.applied += len(ticks)
	return nil
}

// The request and response shapes are those of docs/TASK.md "Eval ticks" and
// "Response formats"; no request carries a token: the endpoint is public.
func TestEvalTicks(t *testing.T) {
	const example = `{"ticks": [
		{"symbol": "EVAL:A", "price": 1.0849, "timestamp": "2026-12-12T15:00:00.120Z"},
		{"symbol": "EVAL:A", "price": 1.0852, "timestamp": "2026-12-12T15:00:00.480Z"}]}`
	late := &service.TickError{Index: 3, Reason: "EVAL:A timestamp 2026-12-12T15:00:00.100Z is before the previous tick"}

	tests := []struct {
		name    string
		body    string
		err     error // what the engine answers
		status  int
		want    string
		applied int
	}{
		{"accepted", example, nil, http.StatusOK, `{"accepted":2}`, 2},
		{"out of order", example, late, http.StatusBadRequest,
			`{"error":"ticks[3]: EVAL:A timestamp 2026-12-12T15:00:00.100Z is before the previous tick"}`, 0},
		{"a live symbol", `{"ticks": [
			{"symbol": "EVAL:A", "price": 1, "timestamp": "2026-12-12T15:00:00Z"},
			{"symbol": "EUR/USD", "price": 1.0849, "timestamp": "2026-12-12T15:00:00Z"}]}`, nil, http.StatusBadRequest,
			`{"error":"ticks[1].symbol \"EUR/USD\" must start with \"EVAL:\": a live symbol gets its ticks only from the feed"}`, 0},
		{"no price", `{"ticks": [{"symbol": "EVAL:A", "timestamp": "2026-12-12T15:00:00Z"}]}`, nil, http.StatusBadRequest,
			`{"error":"ticks[0].price is required: a JSON number such as 1.0849"}`, 0},
		{"timestamp is not RFC 3339", `{"ticks": [{"symbol": "EVAL:A", "price": 1, "timestamp": "12.12.2026 15:00"}]}`, nil, http.StatusBadRequest,
			`{"error":"ticks[0].timestamp is required: an RFC 3339 string such as \"2026-12-12T15:00:00.120Z\""}`, 0},
		{"body of another JSON type", `[1, 2]`, nil, http.StatusBadRequest,
			`{"error":"body is not a valid JSON object: got a JSON array; send {\"ticks\": [...]}"}`, 0},
		{"no ticks", `{}`, nil, http.StatusBadRequest,
			`{"error":"ticks is required: send {\"ticks\": [{\"symbol\": \"EVAL:A\", \"price\": 1.0849, \"timestamp\": \"2026-12-12T15:00:00.120Z\"}]}"}`, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ticks := &fakeTicks{err: tt.err}
			gin.SetMode(gin.TestMode)
			engine := gin.New()
			New(ticks, slog.New(slog.DiscardHandler)).Register(engine)

			w := httptest.NewRecorder()
			engine.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/eval/ticks", strings.NewReader(tt.body)))

			body, _ := io.ReadAll(w.Body)
			if w.Code != tt.status || strings.TrimSpace(string(body)) != tt.want {
				t.Errorf("got %d %s, want %d %s", w.Code, body, tt.status, tt.want)
			}
			if ticks.applied != tt.applied {
				t.Errorf("applied %d ticks, want %d", ticks.applied, tt.applied)
			}
		})
	}
}
