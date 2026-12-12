package condition

import (
	"maps"
	"slices"
	"strings"
	"testing"
)

// step is a fake Values: a missing key is a missing value.
type step map[string]float64

func (s step) Price() (float64, bool)                { v, ok := s["price"]; return v, ok }
func (s step) Indicator(i Indicator) (float64, bool) { v, ok := s[i.String()]; return v, ok }
func (s step) Field(path string) (float64, bool)     { v, ok := s[path]; return v, ok }
func (s step) News() (float64, bool)                 { v, ok := s["news"]; return v, ok }

const taskExample = `{"all": [
  {"left": {"price": {}}, "op": "crosses_above", "right": {"value": 1.085}},
  {"left": {"indicator": {"name": "rsi", "interval": "5min", "time_period": 14}}, "op": "lt", "right": {"value": 40}}
]}`

func TestParse(t *testing.T) {
	cases := []struct {
		name, raw, wantErr string
	}{
		{"V01 interval 13min", `{"left": {"indicator": {"name": "rsi", "interval": "13min", "time_period": 14}}, "op": "lt", "right": {"value": 30}}`,
			`condition.left.indicator.interval: unsupported interval "13min": use one of 1min, 5min, 15min, 30min, 1h, 2h, 4h, 1day`},
		{"V02 operator between", `{"left": {"price": {}}, "op": "between", "right": {"value": 1}}`,
			`condition.op: unknown operator "between": use one of crosses_above, crosses_below, gt, gte, lt, lte`},
		{"V03 operand vibes", `{"left": {"vibes": {}}, "op": "gt", "right": {"value": 1}}`,
			`condition.left: unknown operand "vibes": use one of field, indicator, news, price, value`},
		{"V04 missing right", `{"left": {"price": {}}, "op": "gt"}`, `condition: "right" is missing`},
		{"V06 malformed JSON", `{"left": `, `condition: invalid JSON`},
		{"nested path", `{"any": [{"left": {"price": {}}, "op": "gt", "right": {"value": 1}}, {"all": [{"left": {"price": {}}, "op": "gt", "right": {"value": "1"}}]}]}`,
			`condition.any[1].all[0].right.value: must be a finite number`},
		{"empty all", `{"all": []}`, `condition.all: must be a non-empty array`},
		{"mixed forms", `{"all": [{"left": {"price": {}}, "op": "gt", "right": {"value": 1}}], "op": "gt"}`, `condition: a group must have only one key`},
		{"unknown key", `{"left": {"price": {}}, "op": "gt", "right": {"value": 1}, "note": 1}`, `condition: unknown key "note"`},
		{"zero time_period", `{"left": {"indicator": {"name": "rsi", "interval": "5min", "time_period": 0}}, "op": "lt", "right": {"value": 30}}`,
			`condition.left.indicator.time_period: must be a positive integer`},
		{"one-segment field", `{"left": {"field": "statistics"}, "op": "lt", "right": {"value": 30}}`, `condition.left.field: must be a dotted path`},
		{"too deep", strings.Repeat(`{"all": [`, 33) + `{"left": {"price": {}}, "op": "gt", "right": {"value": 1}}` + strings.Repeat(`]}`, 33),
			`nesting is deeper than 32 levels`},
		{"V07 daily rsi", `{"left": {"indicator": {"name": "rsi", "interval": "1day", "time_period": 14}}, "op": "lt", "right": {"value": 30}}`, ""},
		{"V08 crosses_above", `{"left": {"price": {}}, "op": "crosses_above", "right": {"value": 1.085}}`, ""},
		{"TASK.md example", taskExample, ""},
		{"field", `{"left": {"field": "earnings.earnings.0.surprise_prc"}, "op": "gt", "right": {"value": 0}}`, ""},
		{"news", `{"left": {"news": {}}, "op": "gt", "right": {"value": 0}}`, ""},
		{"news with a body", `{"left": {"news": {"limit": 1}}, "op": "gt", "right": {"value": 0}}`, `condition.left.news: must be an empty object`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse([]byte(tc.raw))
			switch {
			case tc.wantErr == "" && err != nil:
				t.Fatalf("unexpected error: %v", err)
			case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
				t.Fatalf("error = %v, want it to contain %q", err, tc.wantErr)
			}
		})
	}
}

func TestHolds(t *testing.T) {
	cmp := func(op string) string {
		return `{"left": {"price": {}}, "op": "` + op + `", "right": {"value": 10}}`
	}
	nested := `{"all": [
	  {"left": {"price": {}}, "op": "gt", "right": {"value": 5}},
	  {"any": [
	    {"left": {"field": "statistics.pe"}, "op": "lt", "right": {"value": 20}},
	    {"all": [
	      {"left": {"price": {}}, "op": "lt", "right": {"value": 100}},
	      {"left": {"indicator": {"name": "rsi", "interval": "5min", "time_period": 14}}, "op": "lt", "right": {"value": 30}}
	    ]}
	  ]}
	]}`
	cases := []struct {
		name, raw string
		prev      Values
		cur       step
		want      bool
	}{
		{"gt above", cmp("gt"), nil, step{"price": 11}, true},
		{"gt equal", cmp("gt"), nil, step{"price": 10}, false},
		{"gte equal", cmp("gte"), nil, step{"price": 10}, true},
		{"gte below", cmp("gte"), nil, step{"price": 9}, false},
		{"lt below", cmp("lt"), nil, step{"price": 9}, true},
		{"lt equal", cmp("lt"), nil, step{"price": 10}, false},
		{"lte equal", cmp("lte"), nil, step{"price": 10}, true},
		{"lte above", cmp("lte"), nil, step{"price": 11}, false},
		{"gt missing price", cmp("gt"), nil, step{}, false},
		{"lt missing price", cmp("lt"), nil, step{}, false},
		{"crosses_above from below", cmp("crosses_above"), step{"price": 9}, step{"price": 11}, true},
		{"crosses_above from equal", cmp("crosses_above"), step{"price": 10}, step{"price": 11}, true},
		{"crosses_above to equal", cmp("crosses_above"), step{"price": 9}, step{"price": 10}, false},
		{"crosses_above already above", cmp("crosses_above"), step{"price": 11}, step{"price": 12}, false},
		{"crosses_above without prev", cmp("crosses_above"), nil, step{"price": 11}, false},
		{"crosses_above prev missing", cmp("crosses_above"), step{}, step{"price": 11}, false},
		{"crosses_below from above", cmp("crosses_below"), step{"price": 11}, step{"price": 9}, true},
		{"crosses_below from equal", cmp("crosses_below"), step{"price": 10}, step{"price": 9}, true},
		{"crosses_below to equal", cmp("crosses_below"), step{"price": 11}, step{"price": 10}, false},
		{"crosses_below already below", cmp("crosses_below"), step{"price": 9}, step{"price": 8}, false},
		{"crosses_below without prev", cmp("crosses_below"), nil, step{"price": 9}, false},
		{"nested via field", nested, nil, step{"price": 50, "statistics.pe": 15}, true},
		{"nested via inner all", nested, nil, step{"price": 50, "rsi(5min,time_period=14)": 25}, true},
		{"nested inner all fails", nested, nil, step{"price": 150, "rsi(5min,time_period=14)": 25}, false},
		{"nested field missing, rsi high", nested, nil, step{"price": 50, "rsi(5min,time_period=14)": 35}, false},
		{"nested outer fails", nested, nil, step{"price": 4, "statistics.pe": 15}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, err := Parse([]byte(tc.raw))
			if err != nil {
				t.Fatal(err)
			}
			if got := c.Holds(tc.prev, tc.cur); got != tc.want {
				t.Fatalf("Holds = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestFires(t *testing.T) {
	cases := []struct{ active, holds, want bool }{
		{false, false, false},
		{false, true, true},
		{true, true, false},
		{true, false, false},
	}
	for _, tc := range cases {
		if got := Fires(tc.active, tc.holds); got != tc.want {
			t.Errorf("Fires(%v, %v) = %v, want %v", tc.active, tc.holds, got, tc.want)
		}
	}
}

func TestNeedsAndObserve(t *testing.T) {
	c, err := Parse([]byte(taskExample))
	if err != nil {
		t.Fatal(err)
	}

	rsi := Indicator{Name: "rsi", Interval: "5min", Params: "time_period=14"}
	n := c.Needs()
	if !n.Price || !slices.Equal(n.Indicators, []Indicator{rsi}) || len(n.Fields) != 0 {
		t.Fatalf("Needs = %+v", n)
	}
	if p, ok := rsi.Param("time_period"); !ok || p != "14" {
		t.Fatalf("Param(time_period) = %q, %v", p, ok)
	}

	got := c.Observe(step{"price": 1.0852, "rsi(5min,time_period=14)": 38.5})
	want := map[string]float64{"price": 1.0852, "rsi(5min,time_period=14)": 38.5}
	if !maps.Equal(got, want) {
		t.Fatalf("Observe = %v, want %v", got, want)
	}
	if got := c.Observe(step{"price": 1.0852}); !maps.Equal(got, map[string]float64{"price": 1.0852}) {
		t.Fatalf("Observe without rsi = %v", got)
	}

	b, _ := c.MarshalJSON()
	if !strings.HasPrefix(string(b), `{"all":[{"left":{"price":{}},"op":"crosses_above"`) {
		t.Fatalf("MarshalJSON = %s", b)
	}
}
