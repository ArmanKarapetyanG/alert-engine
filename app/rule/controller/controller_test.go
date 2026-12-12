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

	"github.com/ArmanKarapetyanG/alert-engine/app/rule"
	"github.com/ArmanKarapetyanG/alert-engine/app/rule/service"
	"github.com/ArmanKarapetyanG/alert-engine/internal/platform/event"
)

type memoryStore struct {
	rules []rule.Rule
}

func (m *memoryStore) Create(_ context.Context, r *rule.Rule) error {
	r.ID = int64(len(m.rules) + 1)
	m.rules = append(m.rules, *r)
	return nil
}

func (m *memoryStore) List(_ context.Context, userID string) ([]rule.Rule, error) {
	out := []rule.Rule{}
	for _, r := range m.rules {
		if r.UserID == userID && r.ID != 0 {
			out = append(out, r)
		}
	}
	return out, nil
}

func (m *memoryStore) Get(_ context.Context, userID string, id int64) (*rule.Rule, error) {
	for _, r := range m.rules {
		if r.ID == id && r.UserID == userID {
			return &r, nil
		}
	}
	return nil, rule.ErrNotFound
}

func (m *memoryStore) Delete(_ context.Context, userID string, id int64) error {
	for i, r := range m.rules {
		if r.ID == id && r.UserID == userID {
			m.rules[i].ID = 0
			return nil
		}
	}
	return rule.ErrNotFound
}

func (m *memoryStore) Count(ctx context.Context, userID string) (int, error) {
	rules, err := m.List(ctx, userID)
	return len(rules), err
}

// The steps run in order against one engine: each depends on the state the previous left.
func TestRulesAPI(t *testing.T) {
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	svc := service.New(&memoryStore{}, &event.Topic[rule.Created]{}, &event.Topic[rule.Deleted]{})
	New(svc, slog.New(slog.DiscardHandler)).Register(engine)

	valid := `{"name": "ok stream", "symbols": ["EUR/USD"], "condition": {"left": {"price": {}}, "op": "crosses_above", "right": {"value": 1.085}}}`
	steps := []struct {
		name, method, path, body string
		status                   int
		response                 string
	}{
		{"create", http.MethodPost, "/users/u1/rules", valid, http.StatusCreated, `{"rule_id":"1"}`},
		{"list", http.MethodGet, "/users/u1/rules", "", http.StatusOK,
			`{"rules":[{"rule_id":"1","name":"ok stream","symbols":["EUR/USD"],"condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":1.085}}}]}`},
		{"list of another user", http.MethodGet, "/users/u2/rules", "", http.StatusOK, `{"rules":[]}`},
		{"delete of another user", http.MethodDelete, "/users/u2/rules/1", "", http.StatusNotFound, `{"error":"rule 1 not found"}`},
		{"delete", http.MethodDelete, "/users/u1/rules/1", "", http.StatusNoContent, ""},
		{"delete again", http.MethodDelete, "/users/u1/rules/1", "", http.StatusNotFound, `{"error":"rule 1 not found"}`},
		{"delete not a number", http.MethodDelete, "/users/u1/rules/abc", "", http.StatusNotFound, `{"error":"rule abc not found"}`},
		{"malformed JSON", http.MethodPost, "/users/u1/rules", `{"name": `, http.StatusBadRequest,
			`{"error":"body: must be a JSON object with symbols and condition: unexpected end of JSON input"}`},
		{"empty symbols", http.MethodPost, "/users/u1/rules", `{"symbols": [], "condition": {}}`, http.StatusBadRequest,
			`{"error":"symbols: must be a non-empty array of strings, e.g. [\"EUR/USD\"]"}`},
		{"body too large", http.MethodPost, "/users/u1/rules", strings.Repeat(" ", 1<<20+1), http.StatusBadRequest,
			`{"error":"body: must be at most 1048576 bytes"}`},
	}
	for _, step := range steps {
		req := httptest.NewRequest(step.method, step.path, strings.NewReader(step.body))
		rec := httptest.NewRecorder()

		engine.ServeHTTP(rec, req)

		body, _ := io.ReadAll(rec.Body)
		if rec.Code != step.status || string(body) != step.response {
			t.Errorf("%s: got %d %s, want %d %s", step.name, rec.Code, body, step.status, step.response)
		}
	}
}
