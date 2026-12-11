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

// TestEventExtractPacked: the packed JSON gives back the same rows.
func TestEventExtractPacked(t *testing.T) {
	x := EventExtract{Key: "k", Title: "s", Table: "d.t", Domain: "s", Truncated: true, Rows: [][]string{
		{"s", "va", "sa", "1700000100", "pageview", "/a", "google.com", "FI", "mobile", `{"em":"x"}`},
		{"s", "va", "sa", "1700000000", "pageview", "/", "", "", "", ""},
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
}
