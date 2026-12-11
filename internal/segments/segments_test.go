package segments

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

var cols = []string{"session_id", "visitor_id", "day", "landing_page", "source", "country", "device", "pages"}

func rows() [][]string {
	return [][]string{
		{"s1", "v1", "2026-12-01", "/", "search", "FI", "mobile", "/ /contact"},
		{"s2", "v1", "2026-12-03", "/prices", "direct", "FI", "mobile", "/prices"},
		{"s3", "v2", "2026-12-01", "/", "social", "SE", "desktop", "/"},
		{"s4", "v3", "2026-12-02", "/blog/a", "search", "", "desktop", "/blog/a /contact"},
		{"s5", "v3", "2026-12-02", "/", "search", "FI", "desktop", "/"},
		{"", "v9", "2026-12-02", "/", "search", "FI", "desktop", "/"},  // no session id
		{"s1", "v1", "2026-12-01", "/", "search", "FI", "mobile", "/"}, // duplicate
	}
}

func load(t *testing.T) *Dataset {
	t.Helper()
	ds, err := Load(cols, rows())
	if err != nil {
		t.Fatal(err)
	}
	return ds
}

func def(t *testing.T, s string) Definition {
	t.Helper()
	var d Definition
	if err := json.Unmarshal([]byte(s), &d); err != nil {
		t.Fatal(err)
	}
	return d
}

func TestEvaluate(t *testing.T) {
	ds := load(t)
	if ds.Skipped != 1 || ds.Duplicates != 1 {
		t.Fatalf("skipped = %d, duplicates = %d, want 1 and 1", ds.Skipped, ds.Duplicates)
	}
	cases := []struct {
		name     string
		def      string
		sessions int
		visitors int
	}{
		{"everything", `{"match":"all","conditions":[]}`, 5, 3},
		{"source is search", `{"match":"all","conditions":[{"field":"source","op":"is","values":["search"]}]}`, 3, 2},
		{"case-insensitive", `{"match":"all","conditions":[{"field":"source","op":"is","values":["SEARCH"]}]}`, 3, 2},
		{"is not", `{"match":"all","conditions":[{"field":"source","op":"is_not","values":["search","social"]}]}`, 1, 1},
		{"and", `{"match":"all","conditions":[{"field":"source","op":"is","values":["search"]},{"field":"device","op":"is","values":["mobile"]}]}`, 1, 1},
		{"or", `{"match":"any","conditions":[{"field":"country","op":"is","values":["SE"]},{"field":"device","op":"is","values":["mobile"]}]}`, 3, 2},
		{"none value", `{"match":"all","conditions":[{"field":"country","op":"is","values":["(none)"]}]}`, 1, 1},
		{"page visited", `{"match":"all","conditions":[{"field":"page","op":"is","values":["/contact"]}]}`, 2, 2},
		{"page not visited", `{"match":"all","conditions":[{"field":"page","op":"not_contains","values":["contact"]}]}`, 3, 3},
		{"landing starts with", `{"match":"all","conditions":[{"field":"landing_page","op":"starts_with","values":["/blog"]}]}`, 1, 1},
		// v3's two sessions are on one day: the first by session id is new.
		{"returning", `{"match":"all","conditions":[{"field":"visitor_type","op":"is","values":["returning"]}]}`, 2, 2},
		{"new", `{"match":"all","conditions":[{"field":"visitor_type","op":"is","values":["new"]}]}`, 3, 3},
		{"starts with none", `{"match":"all","conditions":[{"field":"landing_page","op":"starts_with","values":["(none)"]}]}`, 0, 0},
		{"visits gte 2", `{"match":"all","conditions":[{"field":"visits","op":"gte","values":["2"]}]}`, 4, 2},
		{"group", `{"match":"all","conditions":[{"field":"device","op":"is","values":["desktop"]},{"match":"any","conditions":[{"field":"country","op":"is","values":["SE"]},{"field":"landing_page","op":"contains","values":["blog"]}]}]}`, 2, 2},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			res, err := ds.Evaluate(context.Background(), Request{Start: "2026-12-01", End: "2026-12-03", Segments: []Definition{def(t, c.def)}})
			if err != nil {
				t.Fatal(err)
			}
			got := res.Segments[0]
			if got.Sessions != c.sessions || got.Visitors != c.visitors {
				t.Fatalf("got %d sessions %d visitors, want %d %d", got.Sessions, got.Visitors, c.sessions, c.visitors)
			}
		})
	}
}

func TestRangeAndDaily(t *testing.T) {
	ds := load(t)
	res, err := ds.Evaluate(context.Background(), Request{Start: "2026-12-02", End: "2026-12-04", Segments: []Definition{{Match: "all"}}, Detail: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.Total.Sessions != 3 || res.Total.Visitors != 2 {
		t.Fatalf("total = %+v", res.Total)
	}
	if len(res.Total.Daily) != 3 || res.Total.Daily[0].Sessions != 2 || res.Total.Daily[2].Sessions != 0 {
		t.Fatalf("daily = %+v", res.Total.Daily)
	}
	if res.Range.Min != "2026-12-01" || res.Range.Max != "2026-12-03" {
		t.Fatalf("range = %+v", res.Range)
	}
	// visits counts only sessions in range: v1 has one session in range.
	r2, _ := ds.Evaluate(context.Background(), Request{Start: "2026-12-02", End: "2026-12-04", Segments: []Definition{def(t, `{"match":"all","conditions":[{"field":"visits","op":"gte","values":["2"]}]}`)}})
	if r2.Segments[0].Sessions != 2 {
		t.Fatalf("visits in range: %+v", r2.Segments[0])
	}
	if res.Segments[0].Top["page"][0].Value != "/" {
		t.Fatalf("top pages = %+v", res.Segments[0].Top["page"])
	}
	// Default range: 30 days ending at the newest day.
	r3, err := ds.Evaluate(context.Background(), Request{})
	if err != nil || r3.Range.End != "2026-12-03" || r3.Range.Start != "2026-11-04" {
		t.Fatalf("default range = %+v %v", r3.Range, err)
	}
}

func TestFields(t *testing.T) {
	ds := load(t)
	res, _ := ds.Evaluate(context.Background(), Request{Start: "2026-12-01", End: "2026-12-03"})
	names := []string{}
	for _, f := range res.Fields {
		names = append(names, f.Name)
	}
	got := strings.Join(names, ",")
	if got != "source,landing_page,page,country,device,visitor_type,visits" {
		t.Fatalf("fields = %s", got)
	}
}

func TestValidate(t *testing.T) {
	bad := []string{
		`{"match":"some","conditions":[]}`,
		`{"match":"all","conditions":[{"field":"sql","op":"is","values":["x"]}]}`,
		`{"match":"all","conditions":[{"field":"source","op":"contains","values":["x"]}]}`,
		`{"match":"all","conditions":[{"field":"source","op":"is","values":[]}]}`,
		`{"match":"all","conditions":[{"field":"visits","op":"gte","values":["two"]}]}`,
		`{"match":"all","conditions":[{"match":"any","conditions":[{"match":"all","conditions":[]}]}]}`,
		`{"match":"all","conditions":[{"match":"any","field":"source","conditions":[]}]}`,
	}
	for _, b := range bad {
		var d Definition
		if err := json.Unmarshal([]byte(b), &d); err != nil {
			t.Fatal(err)
		}
		if err := d.Validate(); err == nil {
			t.Errorf("no error for %s", b)
		}
	}
	long := Definition{Match: "all"}
	for i := 0; i <= MaxConditions; i++ {
		long.Conditions = append(long.Conditions, Condition{Field: "source", Op: "is", Values: []string{"x"}})
	}
	if long.Validate() == nil {
		t.Error("no error past the condition limit")
	}
}

func TestRequestValueBudget(t *testing.T) {
	ds := load(t)
	var segs []Definition
	for i := 0; i < 11; i++ {
		d := Definition{Match: "all"}
		vals := make([]string, MaxValues)
		for j := range vals {
			vals[j] = "x"
		}
		d.Conditions = []Condition{{Field: "page", Op: "not_contains", Values: vals}}
		segs = append(segs, d)
	}
	if _, err := ds.Evaluate(context.Background(), Request{Segments: segs}); err == nil {
		t.Fatal("no error past MaxRequestValues")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := ds.Evaluate(ctx, Request{Segments: segs[:1]}); err == nil {
		t.Fatal("no error on an ended context")
	}
}

func TestLoadNeedsColumns(t *testing.T) {
	if _, err := Load([]string{"session_id", "day"}, nil); err == nil {
		t.Fatal("no error without visitor_id")
	}
}
