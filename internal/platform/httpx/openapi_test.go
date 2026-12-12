package httpx

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestOpenAPIDocument(t *testing.T) {
	var doc map[string]any
	if err := json.Unmarshal(openAPIDocument, &doc); err != nil {
		t.Fatalf("openapi.json is not valid JSON: %v", err)
	}

	// The endpoints of docs/TASK.md "Engine API" plus the health check and the feed status.
	operations := []struct{ path, method string }{
		{"/users/{user_id}/rules", "post"},
		{"/users/{user_id}/rules", "get"},
		{"/users/{user_id}/rules/{rule_id}", "delete"},
		{"/users/{user_id}/alerts", "get"},
		{"/users/{user_id}/rules/{rule_id}/backtest", "get"},
		{"/eval/ticks", "post"},
		{"/api/health", "get"},
		{"/api/feed", "get"},
	}
	paths, _ := doc["paths"].(map[string]any)
	for _, op := range operations {
		item, _ := paths[op.path].(map[string]any)
		if _, ok := item[op.method]; !ok {
			t.Errorf("%s %s is not described", strings.ToUpper(op.method), op.path)
		}
	}

	var walk func(node any)
	walk = func(node any) {
		switch v := node.(type) {
		case map[string]any:
			if ref, ok := v["$ref"].(string); ok {
				var target any = doc
				for _, part := range strings.Split(strings.TrimPrefix(ref, "#/"), "/") {
					obj, _ := target.(map[string]any)
					target = obj[part]
				}
				if !strings.HasPrefix(ref, "#/components/") || target == nil {
					t.Errorf("$ref %s does not resolve to a component", ref)
				}
			}
			for _, child := range v {
				walk(child)
			}
		case []any:
			for _, child := range v {
				walk(child)
			}
		}
	}
	walk(doc)
}
