package service

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/vesahyp/clavesa/internal/observability"
)

// TestMarshalWithinCap: over the cap, widget results go first, then
// table snapshots, each with a note; the runs part stays.
func TestMarshalWithinCap(t *testing.T) {
	big := strings.Repeat("x", 4000)
	widgets := map[string]*observability.QueryResult{}
	for _, k := range []string{"a", "b", "c"} {
		widgets[k] = &observability.QueryResult{Columns: []observability.SampleTableColumn{{Name: "v"}}, Rows: [][]string{{big}}}
	}
	sum := &WorkspaceSummary{Name: "w", Drill: &SummaryDrill{
		Pipelines: map[string]PipelineDrill{"p": {Name: "p"}},
		Snapshot:  &DrillSnapshot{Widgets: widgets, Snapshots: map[string]*observability.SnapshotsResult{"d.t": {}}},
	}}
	body, err := marshalWithinCap(sum, 9000)
	if err != nil {
		t.Fatal(err)
	}
	if len(body) > 9000 {
		t.Fatalf("body %d bytes, over the cap", len(body))
	}
	s := string(body)
	if !strings.Contains(s, "left out") || !strings.Contains(s, `"p"`) || !strings.Contains(s, `"d.t"`) {
		t.Errorf("want a note, the runs part and the table snapshot kept: %s", s[:200])
	}
	if len(sum.Drill.Snapshot.Widgets) != 3 {
		t.Error("the caller's summary was changed")
	}
}

// TestMarshalWithinCapEventsFirst: over the cap the oldest events go
// before any widget, and the newest events stay (ADR-038 review finding 1).
func TestMarshalWithinCapEventsFirst(t *testing.T) {
	var rows [][]string
	for i := 0; i < 2000; i++ {
		rows = append(rows, []string{"s", fmt.Sprintf("v%04d", i), fmt.Sprintf("s%04d", i), fmt.Sprint(2_000_000 - i), "pageview", "/", "", "FI", "mobile", ""})
	}
	widgets := map[string]*observability.QueryResult{"a": {Columns: []observability.SampleTableColumn{{Name: "v"}}, Rows: [][]string{{"1"}}}}
	sum := &WorkspaceSummary{Name: "w", Drill: &SummaryDrill{
		Snapshot: &DrillSnapshot{Widgets: widgets, Events: []EventExtract{{Key: "k", Domain: "s", Rows: rows}}},
	}}
	body, err := marshalWithinCap(sum, 30000)
	if err != nil {
		t.Fatal(err)
	}
	if len(body) > 30000 {
		t.Fatalf("body %d bytes, over the cap", len(body))
	}
	var got WorkspaceSummary
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	snap := got.Drill.Snapshot
	if len(snap.Widgets) != 1 {
		t.Errorf("a widget was dropped before the events")
	}
	ev := snap.Events[0]
	if !ev.Truncated || len(ev.Rows) == 0 || len(ev.Rows) >= 2000 || ev.Rows[0][1] != "v0000" {
		t.Errorf("want the newest events kept and truncated: %d rows, first %v", len(ev.Rows), ev.Rows[0])
	}
	if len(sum.Drill.Snapshot.Events[0].Rows) != 2000 {
		t.Error("the caller's summary was changed")
	}
}

// TestMarshalWithinCapPicksFirst: the results for the other select values
// go before the sample rows and the widgets, the largest first.
func TestMarshalWithinCapPicksFirst(t *testing.T) {
	res := func(n int) *observability.QueryResult {
		return &observability.QueryResult{Rows: [][]string{{strings.Repeat("x", n)}}}
	}
	sum := &WorkspaceSummary{Name: "w", Drill: &SummaryDrill{Snapshot: &DrillSnapshot{
		Widgets: map[string]*observability.QueryResult{"a": res(1)},
		Picks:   map[string]*observability.QueryResult{"big": res(5000), "small": res(10)},
		Samples: map[string]*observability.SampleTableResult{"d.t": {Rows: [][]string{{"1"}}}},
	}}}
	body, err := marshalWithinCap(sum, 3000)
	if err != nil {
		t.Fatal(err)
	}
	var got WorkspaceSummary
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	snap := got.Drill.Snapshot
	if snap.Picks["big"] != nil || snap.Picks["small"] == nil || len(snap.Widgets) != 1 || len(snap.Samples) != 1 || len(snap.Notes) != 1 {
		t.Errorf("snapshot = %+v", snap)
	}
	if len(sum.Drill.Snapshot.Picks) != 2 {
		t.Error("the caller's summary was changed")
	}
}

// TestEventExtractPacked: the packed JSON gives back the same rows.
func TestEventExtractPacked(t *testing.T) {
	x := EventExtract{Key: "k", Title: "s", Table: "d.t", Domain: "s", Truncated: true, Rows: [][]string{
		{"s", "va", "sa", "1700000100", "pageview", "/a", "google.com", "FI", "mobile", `{"em":"x"}`, "fi-FI"},
		{"s", "va", "sa", "1700000000", "pageview", "/", "", "", "", "", "fi-FI"},
		{"s", "vb", "sb", "1700000000", "pageview", "/", "", "", "", "", ""},
	}}
	b, err := json.Marshal(x)
	if err != nil {
		t.Fatal(err)
	}
	var y EventExtract
	if err := json.Unmarshal(b, &y); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(x, y) {
		t.Errorf("round trip:\n%v\n%v\n%s", x, y, b)
	}
	// The language travels once per visitor, not on every row (ADR-040).
	var p struct {
		Langs []int `json:"langs"`
	}
	if err := json.Unmarshal(b, &p); err != nil || len(p.Langs) != 2 {
		t.Errorf("langs: %v %v", p.Langs, err)
	}
	// A summary from before ADR-040 has no langs: every row reads with
	// an empty language.
	old := []byte(`{"key":"k","domain":"s","dict":["","va","sa","pageview","/"],"rows":[[1,2,1700000000,3,4,0,0,0,0]]}`)
	var z EventExtract
	if err := json.Unmarshal(old, &z); err != nil || len(z.Rows) != 1 || len(z.Rows[0]) != 11 || z.Rows[0][10] != "" {
		t.Errorf("old summary: %v %v", z.Rows, err)
	}
}

func TestBrowserLang(t *testing.T) {
	for _, c := range []struct{ col, raw, want string }{
		{"", `{"bl":"fi-fi"}`, "fi-FI"},
		{"EN", "", "en"},
		{"zh-hant-tw", "", "zh-Hant-TW"},
		{"", `{"bl":"<script>"}`, ""},
		{"", `{"bl":"en-US-x-very-long-tag-here"}`, ""},
		{"", `{"v":"fi"}`, ""},
		{"sv-FI", `{"bl":"fi"}`, "sv-FI"},
	} {
		if got := browserLang(c.col, c.raw); got != c.want {
			t.Errorf("browserLang(%q, %q) = %q, want %q", c.col, c.raw, got, c.want)
		}
	}
	if eventProps(`{"bl":"fi","v":"x"}`) != `{"v":"x"}` {
		t.Error("bl stays in the properties")
	}
}

// TestMarshalWithinCapNotebooksFirst: over the cap the notebooks go before
// the sample rows and the widgets, the largest first, each with a note
// (ADR-046); the source specs stay.
func TestMarshalWithinCapNotebooksFirst(t *testing.T) {
	widgets := map[string]*observability.QueryResult{"a": {Columns: []observability.SampleTableColumn{{Name: "v"}}, Rows: [][]string{{"1"}}}}
	sum := &WorkspaceSummary{Name: "w", Drill: &SummaryDrill{
		Tree: map[string]string{
			"clavesa.json":              "{}",
			".clavesa/sources/web.json": `{"name":"web"}`,
			"notebooks/small.ipynb":     strings.Repeat("s", 1000),
			"notebooks/big.ipynb":       strings.Repeat("b", 6000),
		},
		Snapshot: &DrillSnapshot{Widgets: widgets, Samples: map[string]*observability.SampleTableResult{"d.t": {Rows: [][]string{{"1"}}}}},
	}}
	body, err := marshalWithinCap(sum, 3000)
	if err != nil {
		t.Fatal(err)
	}
	var got WorkspaceSummary
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if _, ok := got.Drill.Tree["notebooks/big.ipynb"]; ok {
		t.Error("the big notebook was kept")
	}
	if _, ok := got.Drill.Tree["notebooks/small.ipynb"]; !ok {
		t.Error("the small notebook was dropped although the cap fit without it")
	}
	if _, ok := got.Drill.Tree[".clavesa/sources/web.json"]; !ok {
		t.Error("the source spec was dropped")
	}
	if len(got.Drill.Notes) != 1 || !strings.Contains(got.Drill.Notes[0], "big.ipynb") {
		t.Errorf("notes: %v", got.Drill.Notes)
	}
	if len(got.Drill.Snapshot.Widgets) != 1 || len(got.Drill.Snapshot.Samples) != 1 {
		t.Error("snapshot parts dropped before the cap needed them")
	}
	if len(sum.Drill.Tree) != 4 {
		t.Error("the caller's summary was changed")
	}
}
