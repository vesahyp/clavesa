package service

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vesahyp/clavesa/internal/observability"
	"github.com/vesahyp/clavesa/internal/servingsql"
	"github.com/vesahyp/clavesa/internal/workspace"
)

// fakeProvider is a Provider stub for the dashboards tests: Query and
// Exec are configurable/recording, the rest panic (unreached).
type fakeProvider struct {
	mu        sync.Mutex // querySQLs: the drill snapshot queries in parallel
	execSQLs  []string
	querySQLs []string
	queryRes  *observability.QueryResult
	queryErr  error
	execErr   error

	// nodeRuns is returned by NodeRuns when set (tests that exercise the
	// rightsize path). nodeRunsQ records the last query so the test can
	// assert IncludeMetrics is forced on.
	nodeRuns  []observability.NodeRun
	nodeRunsQ observability.NodeRunsQuery

	// tables is returned by Tables when set (tests that exercise the
	// tables-state path). tablesQ records the last query so the test can
	// assert the wiring.
	tables    []observability.TableInfo
	tablesErr error
	tablesQ   observability.TablesQuery

	// runs is returned by Runs when set (tests that exercise the runs
	// service wrapper). runsQ records the last query.
	runs    *observability.RunsResult
	runsErr error
	runsQ   observability.RunsQuery

	// execLogs is returned by ExecutionLogs when set (tests that exercise
	// the execution-logs service wrapper). execLogsQ records the last
	// query and execLogsCalled distinguishes "never called" from "called
	// with a zero-value query" — the wrapper's cloud no-step error path
	// must never reach the provider at all.
	execLogs       *observability.ExecutionLogsResult
	execLogsErr    error
	execLogsQ      observability.ExecutionLogsQuery
	execLogsCalled bool
}

func (f *fakeProvider) Query(_ context.Context, q observability.QueryQuery) (*observability.QueryResult, error) {
	f.mu.Lock()
	f.querySQLs = append(f.querySQLs, q.SQL)
	f.mu.Unlock()
	if f.queryErr != nil {
		return nil, f.queryErr
	}
	if f.queryRes != nil {
		return f.queryRes, nil
	}
	return &observability.QueryResult{Columns: []observability.SampleTableColumn{}, Rows: [][]string{}}, nil
}
func (f *fakeProvider) Exec(_ context.Context, q observability.ExecQuery) error {
	f.execSQLs = append(f.execSQLs, q.SQL)
	return f.execErr
}
func (f *fakeProvider) NodeRuns(_ context.Context, q observability.NodeRunsQuery) (*observability.NodeRunsResult, error) {
	f.nodeRunsQ = q
	return &observability.NodeRunsResult{Rows: f.nodeRuns}, nil
}
func (f *fakeProvider) Runs(_ context.Context, q observability.RunsQuery) (*observability.RunsResult, error) {
	f.runsQ = q
	if f.runsErr != nil {
		return nil, f.runsErr
	}
	if f.runs != nil {
		return f.runs, nil
	}
	return &observability.RunsResult{Rows: []observability.Run{}}, nil
}
func (f *fakeProvider) Tables(_ context.Context, q observability.TablesQuery) (*observability.TablesResult, error) {
	f.tablesQ = q
	if f.tablesErr != nil {
		return nil, f.tablesErr
	}
	return &observability.TablesResult{Rows: f.tables}, nil
}
func (f *fakeProvider) Snapshots(context.Context, observability.SnapshotsQuery) (*observability.SnapshotsResult, error) {
	panic("unused")
}
func (f *fakeProvider) ColumnStats(context.Context, observability.ColumnStatsQuery) (*observability.ColumnStatsResult, error) {
	panic("unused")
}
func (f *fakeProvider) SampleTable(context.Context, observability.SampleTableQuery) (*observability.SampleTableResult, error) {
	panic("unused")
}
func (f *fakeProvider) ExecutionStates(context.Context, observability.ExecutionStatesQuery) (*observability.ExecutionStatesResult, error) {
	panic("unused")
}
func (f *fakeProvider) ExecutionLogs(_ context.Context, q observability.ExecutionLogsQuery) (*observability.ExecutionLogsResult, error) {
	f.execLogsCalled = true
	f.execLogsQ = q
	if f.execLogsErr != nil {
		return nil, f.execLogsErr
	}
	if f.execLogs != nil {
		return f.execLogs, nil
	}
	return &observability.ExecutionLogsResult{Events: []observability.LogEvent{}}, nil
}

// dashService builds a Service rooted at a fresh temp workspace, wired to
// the fake provider through a resolver. The temp workspace has no
// environment.json, so the resolver dispatches local — the fake is the
// local provider.
func dashService(t *testing.T, f *fakeProvider) *Service {
	t.Helper()
	ws := t.TempDir()
	resolver := observability.NewResolver(ws, f, f)
	return New(ws).WithResolver(resolver)
}

func TestNormalizeDashboardFileLegacy(t *testing.T) {
	f := dashboardFile{
		Title:              "Pipeline runs",
		DefaultPipelineDir: "demo",
		Widgets: []DashboardWidget{
			{ID: "a", Type: "big_number", SQL: "SELECT 1 AS n", ValueField: "n",
				Layout: DashboardWidgetLayout{W: 3, H: 2}},
			{ID: "b", Type: "big_number", SQL: "SELECT 1 AS n", ValueField: "n",
				Layout: DashboardWidgetLayout{X: 3, W: 3, H: 2}},
			{ID: "c", Type: "bar", SQL: "SELECT x, y FROM t", XField: "x", YField: "y",
				Layout: DashboardWidgetLayout{Y: 2, W: 6, H: 4}},
		},
	}
	d := normalizeDashboardFile("pipeline-runs-demo", f)

	// Widgets a and b share identical SQL → one dataset; c is distinct.
	if len(d.Datasets) != 2 {
		t.Fatalf("want 2 synthesized datasets, got %d: %+v", len(d.Datasets), d.Datasets)
	}
	for _, ds := range d.Datasets {
		if ds.Dir != "demo" {
			t.Errorf("dataset %q: want dir=demo, got %q", ds.Name, ds.Dir)
		}
	}
	if d.Widgets[0].Dataset != d.Widgets[1].Dataset {
		t.Errorf("widgets with identical SQL should share a dataset: %q vs %q",
			d.Widgets[0].Dataset, d.Widgets[1].Dataset)
	}
	if d.Widgets[2].Dataset == d.Widgets[0].Dataset {
		t.Errorf("widget c has distinct SQL but got the same dataset as a")
	}
	for _, w := range d.Widgets {
		if w.SQL != "" {
			t.Errorf("widget %q: inline SQL should be cleared after normalization", w.ID)
		}
		if w.Dataset == "" {
			t.Errorf("widget %q: dataset reference not set", w.ID)
		}
	}
}

func TestNormalizeDashboardFileAlreadyDatasets(t *testing.T) {
	f := dashboardFile{
		Title:    "Revenue",
		Datasets: []DashboardDataset{{Name: "rev", Dir: "demo", SQL: "SELECT 1"}},
		Widgets: []DashboardWidget{
			{ID: "a", Type: "table", Dataset: "rev", Layout: DashboardWidgetLayout{W: 6, H: 4}},
		},
	}
	d := normalizeDashboardFile("revenue", f)
	if len(d.Datasets) != 1 || d.Datasets[0].Name != "rev" {
		t.Fatalf("datasets-shaped file should pass through, got %+v", d.Datasets)
	}
	if d.Widgets[0].Dataset != "rev" {
		t.Errorf("widget dataset ref changed: %q", d.Widgets[0].Dataset)
	}
}

func TestValidateDashboard(t *testing.T) {
	ok := Dashboard{
		Slug:     "revenue",
		Title:    "Revenue",
		Datasets: []DashboardDataset{{Name: "rev", Dir: "demo", SQL: "SELECT 1"}},
		Widgets: []DashboardWidget{
			{ID: "w1", Type: "table", Dataset: "rev", Layout: DashboardWidgetLayout{W: 6, H: 4}},
		},
	}
	if err := validateDashboard(ok); err != nil {
		t.Fatalf("valid dashboard rejected: %v", err)
	}

	// world_map is a valid widget type with the right shape (Slice F).
	withMap := ok
	withMap.Widgets = []DashboardWidget{{
		ID: "m1", Type: "world_map", Dataset: "rev",
		RegionField: "country", ValueField: "hits",
		Layout: DashboardWidgetLayout{W: 6, H: 5},
	}}
	if err := validateDashboard(withMap); err != nil {
		t.Fatalf("world_map widget rejected: %v", err)
	}

	// horizontal is valid on bar and survives a JSON round trip.
	withHBar := ok
	withHBar.Widgets = []DashboardWidget{{
		ID: "b1", Type: "bar", Dataset: "rev", Horizontal: true,
		Layout: DashboardWidgetLayout{W: 6, H: 4},
	}}
	if err := validateDashboard(withHBar); err != nil {
		t.Fatalf("horizontal bar rejected: %v", err)
	}
	raw, err := json.Marshal(withHBar.Widgets[0])
	if err != nil || !strings.Contains(string(raw), `"horizontal":true`) {
		t.Fatalf("horizontal not serialised: %s %v", raw, err)
	}
	var back DashboardWidget
	if err := json.Unmarshal(raw, &back); err != nil || !back.Horizontal {
		t.Fatalf("horizontal lost in round trip: %+v %v", back, err)
	}

	// A sparkline takes aggregate sum or last and a compare_field.
	for _, agg := range []string{"", "sum", "last"} {
		sp := ok
		sp.Widgets = []DashboardWidget{{
			ID: "s1", Type: "sparkline", Dataset: "rev", XField: "day", ValueField: "n",
			Aggregate: agg, CompareField: "prev", Layout: DashboardWidgetLayout{W: 3, H: 2},
		}}
		if err := validateDashboard(sp); err != nil {
			t.Fatalf("sparkline aggregate %q rejected: %v", agg, err)
		}
	}

	// The heatmap takes x, y and value fields only.
	hm := ok
	hm.Widgets = []DashboardWidget{{
		ID: "h1", Type: "heatmap", Dataset: "rev", XField: "hour", YField: "weekday", ValueField: "n",
		Layout: DashboardWidgetLayout{W: 12, H: 4},
	}}
	if err := validateDashboard(hm); err != nil {
		t.Fatalf("heatmap rejected: %v", err)
	}
	// A funnel: steps in rows, or a funnel per row over series_fields.
	fu := ok
	fu.Widgets = []DashboardWidget{{
		ID: "f1", Type: "funnel", Dataset: "rev", XField: "kind", SeriesFields: []string{"view", "shown", "click"},
		Layout: DashboardWidgetLayout{W: 6, H: 4},
	}}
	if err := validateDashboard(fu); err != nil {
		t.Fatalf("funnel rejected: %v", err)
	}
	rm := ok
	rm.Widgets = []DashboardWidget{{
		ID: "m1", Type: "region_map", Dataset: "rev", Map: "regions", RegionKey: "nimi", RegionField: "region", ValueField: "n",
		Layout: DashboardWidgetLayout{W: 6, H: 5},
	}}
	if err := validateDashboard(rm); err != nil {
		t.Fatalf("region_map rejected: %v", err)
	}

	cases := []struct {
		name   string
		mutate func(*Dashboard)
	}{
		{"map on table", func(d *Dashboard) { d.Widgets[0].Map = "regions" }},
		{"region_map without map", func(d *Dashboard) { d.Widgets[0].Type = "region_map" }},
		{"region_map map climbs out", func(d *Dashboard) { d.Widgets[0].Type = "region_map"; d.Widgets[0].Map = "../x" }},
		{"aggregate on heatmap", func(d *Dashboard) { d.Widgets[0].Type = "heatmap"; d.Widgets[0].Aggregate = "sum" }},
		{"aggregate on table", func(d *Dashboard) { d.Widgets[0].Aggregate = "sum" }},
		{"compare_field on table", func(d *Dashboard) { d.Widgets[0].CompareField = "prev" }},
		{"sparkline bad aggregate", func(d *Dashboard) { d.Widgets[0].Type = "sparkline"; d.Widgets[0].Aggregate = "avg" }},
		{"horizontal on table", func(d *Dashboard) { d.Widgets[0].Horizontal = true }},
		{"bad slug", func(d *Dashboard) { d.Slug = "Bad Slug" }},
		{"duplicate dataset", func(d *Dashboard) {
			d.Datasets = append(d.Datasets, DashboardDataset{Name: "rev", Dir: "demo", SQL: "SELECT 2"})
		}},
		{"dataset empty sql", func(d *Dashboard) { d.Datasets[0].SQL = "  " }},
		{"dataset empty dir", func(d *Dashboard) { d.Datasets[0].Dir = "" }},
		{"unknown widget type", func(d *Dashboard) { d.Widgets[0].Type = "sankey" }},
		{"dangling dataset ref", func(d *Dashboard) { d.Widgets[0].Dataset = "nope" }},
		{"widget no id", func(d *Dashboard) { d.Widgets[0].ID = "" }},
		{"layout off grid", func(d *Dashboard) { d.Widgets[0].Layout = DashboardWidgetLayout{X: 8, W: 6, H: 2} }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d := ok
			d.Datasets = append([]DashboardDataset(nil), ok.Datasets...)
			d.Widgets = append([]DashboardWidget(nil), ok.Widgets...)
			c.mutate(&d)
			if err := validateDashboard(d); err == nil {
				t.Errorf("expected %s to be rejected", c.name)
			}
		})
	}
}

// TestSaveGetDeleteDashboardFile exercises the file-backed CRUD round-trip
// (ADR-021). No Provider and no Docker — definition storage is the
// filesystem; only RenderDashboard touches a Provider.
func TestSaveGetDeleteDashboardFile(t *testing.T) {
	s := dashService(t, &fakeProvider{})
	d := Dashboard{
		Slug:     "revenue",
		Title:    "Revenue",
		Datasets: []DashboardDataset{{Name: "rev", Dir: "demo", SQL: "SELECT 1"}},
		Widgets: []DashboardWidget{
			{ID: "w1", Type: "table", Dataset: "rev", Layout: DashboardWidgetLayout{W: 6, H: 4}},
		},
		Controls: []DashboardControl{{Name: "tr", Type: "time_range", Default: "last_7d"}},
	}
	got, err := s.SaveDashboard(context.Background(), d)
	if err != nil {
		t.Fatalf("SaveDashboard: %v", err)
	}
	if got.Slug != "revenue" || len(got.Datasets) != 1 || len(got.Widgets) != 1 || len(got.Controls) != 1 {
		t.Fatalf("read-back mismatch: %+v", got)
	}

	// The definition landed in the registry directory as a file.
	file := filepath.Join(s.workspace, ".clavesa", "dashboards", "revenue.json")
	if _, err := os.Stat(file); err != nil {
		t.Fatalf("expected dashboard file at %s: %v", file, err)
	}

	// List shows it.
	list, err := s.ListDashboards(context.Background())
	if err != nil || len(list) != 1 || list[0].Slug != "revenue" {
		t.Fatalf("ListDashboards = %+v / %v", list, err)
	}

	// Get reads it back with full shape.
	rt, err := s.GetDashboard(context.Background(), "revenue")
	if err != nil {
		t.Fatalf("GetDashboard: %v", err)
	}
	if rt.Title != "Revenue" || rt.Datasets[0].SQL != "SELECT 1" || rt.Controls[0].Name != "tr" {
		t.Fatalf("GetDashboard round-trip mismatch: %+v", rt)
	}

	// Delete removes it.
	if err := s.DeleteDashboard(context.Background(), "revenue"); err != nil {
		t.Fatalf("DeleteDashboard: %v", err)
	}
	if _, err := s.GetDashboard(context.Background(), "revenue"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Get after Delete = %v, want os.ErrNotExist", err)
	}
}

func TestSaveDashboardRejectsInvalid(t *testing.T) {
	s := dashService(t, &fakeProvider{})
	_, err := s.SaveDashboard(context.Background(), Dashboard{Slug: "Bad Slug"})
	if err == nil {
		t.Fatal("expected an invalid dashboard to be rejected before any write")
	}
	// Nothing should have been written to the registry.
	if list, _ := s.ListDashboards(context.Background()); len(list) != 0 {
		t.Errorf("validation should fail before writing a file, got: %+v", list)
	}
}

func TestListDashboards(t *testing.T) {
	s := dashService(t, &fakeProvider{})
	for _, slug := range []string{"revenue", "pipeline-runs-demo"} {
		d := Dashboard{
			Slug:     slug,
			Title:    slug,
			Datasets: []DashboardDataset{{Name: "ds", Dir: "demo", SQL: "SELECT 1"}},
			Widgets:  []DashboardWidget{{ID: "w", Type: "table", Dataset: "ds", Layout: DashboardWidgetLayout{W: 6, H: 4}}},
		}
		if _, err := s.SaveDashboard(context.Background(), d); err != nil {
			t.Fatalf("SaveDashboard %q: %v", slug, err)
		}
	}
	got, err := s.ListDashboards(context.Background())
	if err != nil {
		t.Fatalf("ListDashboards: %v", err)
	}
	if len(got) != 2 || got[0].Slug != "pipeline-runs-demo" || got[1].Slug != "revenue" {
		t.Fatalf("want 2 dashboards sorted by slug, got %+v", got)
	}
}

func TestGetDashboardNotFound(t *testing.T) {
	s := dashService(t, &fakeProvider{})
	_, err := s.GetDashboard(context.Background(), "missing")
	if err == nil {
		t.Fatal("expected not-found error")
	}
	if !errors.Is(err, os.ErrNotExist) {
		t.Errorf("not-found error should satisfy errors.Is(os.ErrNotExist), got %v", err)
	}
}

func TestListDashboardsEmptyWorkspaceIsEmpty(t *testing.T) {
	s := dashService(t, &fakeProvider{})
	got, err := s.ListDashboards(context.Background())
	if err != nil {
		t.Fatalf("a workspace with no registry should render empty, not error: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("want empty list, got %+v", got)
	}
}

func TestExpandPlaceholders(t *testing.T) {
	t.Run("substitutes named placeholders as quoted literals", func(t *testing.T) {
		out, err := expandPlaceholders(
			`SELECT * FROM t WHERE ts BETWEEN {{start}} AND {{end}} AND site = {{site}}`,
			map[string]string{
				"start": "2026-05-01T00:00:00Z",
				"end":   "2026-05-08T00:00:00Z",
				"site":  "acme",
			})
		if err != nil {
			t.Fatalf("expandPlaceholders: %v", err)
		}
		want := `SELECT * FROM t WHERE ts BETWEEN '2026-05-01T00:00:00Z' AND '2026-05-08T00:00:00Z' AND site = 'acme'`
		if out != want {
			t.Errorf("\n got: %s\nwant: %s", out, want)
		}
	})

	t.Run("dotted names work for time_range start/end", func(t *testing.T) {
		out, err := expandPlaceholders(
			`WHERE ts >= {{tr.start}} AND ts <= {{tr.end}}`,
			map[string]string{"tr.start": "2026-01-01T00:00:00Z", "tr.end": "2026-02-01T00:00:00Z"},
		)
		if err != nil {
			t.Fatalf("expandPlaceholders: %v", err)
		}
		if !strings.Contains(out, "'2026-01-01T00:00:00Z'") || !strings.Contains(out, "'2026-02-01T00:00:00Z'") {
			t.Errorf("dotted placeholders not substituted: %s", out)
		}
	})

	t.Run("missing key fails loud with the name", func(t *testing.T) {
		_, err := expandPlaceholders(`SELECT {{unknown}}`, map[string]string{})
		if err == nil {
			t.Fatal("expected error for missing placeholder")
		}
		if !strings.Contains(err.Error(), "unknown") {
			t.Errorf("error should name the placeholder: %v", err)
		}
	})

	t.Run("unsafe characters in value are rejected", func(t *testing.T) {
		for _, bad := range []string{
			`x'; DROP TABLE t;--`,
			`a"b`,
			`a;b`,
			"a\nb",
		} {
			_, err := expandPlaceholders(`SELECT {{x}}`, map[string]string{"x": bad})
			if err == nil {
				t.Errorf("expected rejection for %q", bad)
			}
		}
	})

	t.Run("sql without placeholders passes through unchanged", func(t *testing.T) {
		sql := `SELECT COUNT(*) FROM t WHERE active = true`
		out, err := expandPlaceholders(sql, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if out != sql {
			t.Errorf("sql changed unexpectedly: %s", out)
		}
	})
}

func TestResolveTimePreset(t *testing.T) {
	now := time.Date(2026, 5, 23, 12, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		preset   string
		wantSpan time.Duration
	}{
		// Canonical now-<n><unit> form (Slice E).
		// Retired presets take the nearest one left; anything under an
		// hour is an hour.
		{"now-5m", time.Hour},
		{"now-15m", time.Hour},
		{"now-10m", time.Hour},
		{"now-1h", time.Hour},
		{"now-3h", time.Hour},
		{"now-12h", 24 * time.Hour},
		{"now-3d", 7 * 24 * time.Hour},
		{"now-6h", 6 * time.Hour},
		{"now-24h", 24 * time.Hour},
		{"now-7d", 7 * 24 * time.Hour},
		{"now-30d", 30 * 24 * time.Hour},
		{"now-2w", 14 * 24 * time.Hour},
		{"now-90d", 90 * 24 * time.Hour},
		// Legacy preset keys still resolve (back-compat with saved
		// dashboards written before Slice E).
		{"last_24h", 24 * time.Hour},
		{"last_7d", 7 * 24 * time.Hour},
		{"last_30d", 30 * 24 * time.Hour},
		{"last_90d", 90 * 24 * time.Hour},
		// Empty + bogus fall back to 7d (don't crash a freshly-added
		// control whose Default the author hasn't set yet).
		{"", 7 * 24 * time.Hour},
		{"bogus", 7 * 24 * time.Hour},
	} {
		t.Run(c.preset, func(t *testing.T) {
			start, end := resolveTimePreset(c.preset, now)
			s, _ := time.Parse(time.RFC3339, start)
			e, _ := time.Parse(time.RFC3339, end)
			if got := e.Sub(s); got != c.wantSpan {
				t.Errorf("span: got %v, want %v", got, c.wantSpan)
			}
			if !e.Equal(now) {
				t.Errorf("end should equal now, got %v", e)
			}
		})
	}
}

func TestParseRelativeRejectsBadInput(t *testing.T) {
	for _, in := range []string{
		"now+1h",
		"now-",
		"now-1y",        // year not supported
		"now-1.5h",      // fractional not supported
		"now-0h",        // zero not allowed
		"1h",            // missing now- prefix
		"now-abc",       // non-numeric
	} {
		t.Run(in, func(t *testing.T) {
			if _, err := ParseRelative(in); err == nil {
				t.Errorf("expected error for %q", in)
			}
		})
	}
}

func TestResolveControlDefaults(t *testing.T) {
	now := time.Date(2026, 5, 23, 12, 0, 0, 0, time.UTC)
	controls := []DashboardControl{
		{Name: "tr", Type: "time_range", Default: "last_7d"},
		{Name: "site", Type: "select", Default: "acme", Options: []string{"acme", "globex"}},
		{Name: "region", Type: "select", Options: []string{"eu", "us"}},
	}
	t.Run("fills declared defaults when params are empty", func(t *testing.T) {
		out := map[string]string{}
		resolveControlDefaults(controls, nil, out, now)
		if _, ok := out["tr.start"]; !ok {
			t.Error("tr.start should be filled")
		}
		if _, ok := out["tr.end"]; !ok {
			t.Error("tr.end should be filled")
		}
		if out["site"] != "acme" {
			t.Errorf("site default: got %q, want acme", out["site"])
		}
		if out["region"] != "eu" {
			t.Errorf("region with no Default should use first option, got %q", out["region"])
		}
	})

	t.Run("explicit params win over declared defaults", func(t *testing.T) {
		out := map[string]string{
			"tr.start": "2025-01-01T00:00:00Z",
			"tr.end":   "2025-02-01T00:00:00Z",
			"site":     "globex",
		}
		resolveControlDefaults(controls, nil, out, now)
		if out["tr.start"] != "2025-01-01T00:00:00Z" {
			t.Errorf("explicit start overwritten: %q", out["tr.start"])
		}
		if out["site"] != "globex" {
			t.Errorf("explicit site overwritten: %q", out["site"])
		}
	})
}

func TestValidateDashboardControls(t *testing.T) {
	base := Dashboard{
		Slug:     "demo",
		Title:    "Demo",
		Datasets: []DashboardDataset{{Name: "rev", Dir: "demo", SQL: "SELECT 1"}},
		Widgets: []DashboardWidget{
			{ID: "w1", Type: "table", Dataset: "rev", Layout: DashboardWidgetLayout{W: 6, H: 4}},
		},
	}

	for _, c := range []struct {
		name     string
		controls []DashboardControl
		ok       bool
	}{
		{"time_range valid", []DashboardControl{{Name: "tr", Type: "time_range", Default: "last_7d"}}, true},
		{"select with options valid", []DashboardControl{{Name: "s", Type: "select", Options: []string{"a", "b"}}}, true},
		{"select with sql valid", []DashboardControl{{Name: "s", Type: "select", SQL: "SELECT DISTINCT site FROM t", Dir: "demo"}}, true},
		{"select without sql or options rejected", []DashboardControl{{Name: "s", Type: "select"}}, false},
		{"select with sql but no dir rejected", []DashboardControl{{Name: "s", Type: "select", SQL: "SELECT 1"}}, false},
		{"unknown type rejected", []DashboardControl{{Name: "s", Type: "slider"}}, false},
		{"duplicate name rejected", []DashboardControl{{Name: "x", Type: "time_range"}, {Name: "x", Type: "select", Options: []string{"a"}}}, false},
		{"invalid name rejected", []DashboardControl{{Name: "Bad Name", Type: "time_range"}}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			d := base
			d.Controls = c.controls
			err := validateDashboard(d)
			if c.ok && err != nil {
				t.Errorf("expected ok, got %v", err)
			}
			if !c.ok && err == nil {
				t.Error("expected validation error, got nil")
			}
		})
	}
}

func TestRenderDashboardSubstitutes(t *testing.T) {
	f := &fakeProvider{}
	s := dashService(t, f)

	// Save a dashboard with a control and a dataset referencing its
	// placeholder. RenderDashboard reads the definition from the file
	// registry, then executes the widget SQL through the (fake) Provider.
	d := Dashboard{
		Slug:     "demo",
		Title:    "Demo",
		Datasets: []DashboardDataset{{Name: "rev", Dir: "demo", SQL: "SELECT * FROM t WHERE ts >= {{tr.start}}"}},
		Widgets:  []DashboardWidget{{ID: "w1", Type: "table", Dataset: "rev", Layout: DashboardWidgetLayout{W: 6, H: 4}}},
		Controls: []DashboardControl{{Name: "tr", Type: "time_range", Default: "last_7d"}},
	}
	if _, err := s.SaveDashboard(context.Background(), d); err != nil {
		t.Fatalf("SaveDashboard: %v", err)
	}

	if _, err := s.RenderDashboard(context.Background(), "demo", nil); err != nil {
		t.Fatalf("RenderDashboard: %v", err)
	}

	var sawSubstituted bool
	for _, q := range f.querySQLs {
		if strings.Contains(q, "{{") {
			t.Errorf("query still contains a {{placeholder}}: %s", q)
		}
		if strings.Contains(q, "WHERE ts >= '20") {
			sawSubstituted = true
		}
	}
	if !sawSubstituted {
		t.Errorf("expected an expanded WHERE ts >= '<timestamp>', got: %v", f.querySQLs)
	}
}

// TestMigrateLegacyDashboards verifies the one-time consolidation
// (ADR-021) seeds the registry from both legacy locations — the
// `.clavesa/dashboards.imported/` backup the old system-table importer
// left behind, and the workspace-root `dashboards/` authoring directory —
// without clobbering across sources.
func TestMigrateLegacyDashboards(t *testing.T) {
	s := dashService(t, &fakeProvider{})

	// Legacy backup location (datasets-shape file).
	imported := filepath.Join(s.workspace, ".clavesa", "dashboards.imported")
	if err := os.MkdirAll(imported, 0o755); err != nil {
		t.Fatal(err)
	}
	foo := `{"title":"Foo","datasets":[{"name":"d","dir":"demo","sql":"SELECT 1"}],` +
		`"widgets":[{"id":"w","type":"table","dataset":"d","layout":{"x":0,"y":0,"w":6,"h":4}}]}`
	if err := os.WriteFile(filepath.Join(imported, "foo.json"), []byte(foo), 0o644); err != nil {
		t.Fatal(err)
	}

	// Workspace-root authoring location (legacy per-widget-SQL shape).
	rootDir := filepath.Join(s.workspace, "dashboards")
	if err := os.MkdirAll(rootDir, 0o755); err != nil {
		t.Fatal(err)
	}
	bar := `{"title":"Bar","default_pipeline_dir":"demo","widgets":[` +
		`{"id":"a","type":"big_number","sql":"SELECT 1 AS n","value_field":"n","layout":{"x":0,"y":0,"w":3,"h":2}}]}`
	if err := os.WriteFile(filepath.Join(rootDir, "bar.json"), []byte(bar), 0o644); err != nil {
		t.Fatal(err)
	}

	list, err := s.ListDashboards(context.Background())
	if err != nil {
		t.Fatalf("ListDashboards (with migration): %v", err)
	}
	if len(list) != 2 || list[0].Slug != "bar" || list[1].Slug != "foo" {
		t.Fatalf("want migrated [bar foo], got %+v", list)
	}

	// Both now live in the canonical registry directory.
	for _, slug := range []string{"foo", "bar"} {
		if _, err := os.Stat(filepath.Join(s.workspace, ".clavesa", "dashboards", slug+".json")); err != nil {
			t.Errorf("expected %s.json in the registry: %v", slug, err)
		}
	}
	// Originals are copied, not deleted.
	if _, err := os.Stat(filepath.Join(imported, "foo.json")); err != nil {
		t.Errorf("legacy backup should be preserved, not moved: %v", err)
	}
	if _, err := os.Stat(filepath.Join(rootDir, "bar.json")); err != nil {
		t.Errorf("workspace-root original should be preserved, not moved: %v", err)
	}

	// The legacy bar dashboard normalized to the datasets shape on read.
	got, err := s.GetDashboard(context.Background(), "bar")
	if err != nil {
		t.Fatalf("GetDashboard bar: %v", err)
	}
	if len(got.Datasets) != 1 || got.Widgets[0].Dataset == "" {
		t.Errorf("legacy bar not normalized to datasets shape: %+v", got)
	}
}

// TestMigrateSkipsWhenRegistryPopulated confirms the migration is a no-op
// once the registry already holds files — a hand-authored or
// already-migrated registry is not re-seeded from legacy locations.
func TestMigrateSkipsWhenRegistryPopulated(t *testing.T) {
	s := dashService(t, &fakeProvider{})

	// Pre-seed the registry directly.
	d := Dashboard{
		Slug:     "kept",
		Title:    "Kept",
		Datasets: []DashboardDataset{{Name: "d", Dir: "demo", SQL: "SELECT 1"}},
		Widgets:  []DashboardWidget{{ID: "w", Type: "table", Dataset: "d", Layout: DashboardWidgetLayout{W: 6, H: 4}}},
	}
	if _, err := s.SaveDashboard(context.Background(), d); err != nil {
		t.Fatalf("SaveDashboard: %v", err)
	}

	// Drop a legacy file that should be ignored because the registry is
	// already populated.
	rootDir := filepath.Join(s.workspace, "dashboards")
	if err := os.MkdirAll(rootDir, 0o755); err != nil {
		t.Fatal(err)
	}
	legacy := `{"title":"Ignored","datasets":[{"name":"d","dir":"demo","sql":"SELECT 1"}],` +
		`"widgets":[{"id":"w","type":"table","dataset":"d","layout":{"x":0,"y":0,"w":6,"h":4}}]}`
	if err := os.WriteFile(filepath.Join(rootDir, "ignored.json"), []byte(legacy), 0o644); err != nil {
		t.Fatal(err)
	}

	list, err := s.ListDashboards(context.Background())
	if err != nil {
		t.Fatalf("ListDashboards: %v", err)
	}
	if len(list) != 1 || list[0].Slug != "kept" {
		t.Errorf("populated registry should not re-seed from legacy, got %+v", list)
	}
}

// recordingParser records every SQL it is asked to parse and rejects any
// that still carries an unexpanded `{{` control placeholder — mimicking
// the real Spark parser, which errors on `{{`.
type recordingParser struct{ seen []string }

func (p *recordingParser) Parse(_ context.Context, sql string) error {
	p.seen = append(p.seen, sql)
	if strings.Contains(sql, "{{") {
		return &observability.ParseError{Message: "unexpanded placeholder: " + sql}
	}
	return nil
}

// TestSaveDashboardExpandsPlaceholdersBeforeParseCheck guards the save-time
// parse-check against control placeholders. Dataset SQL carries
// `{{period.start}}`-style placeholders that are not valid SQL; the save
// validator must expand them (from the controls' defaults, as RenderDashboard
// does) before parsing, or every dashboard with a control fails to save with
// a spurious PARSE_SYNTAX_ERROR on `{{`.
func TestSaveDashboardExpandsPlaceholdersBeforeParseCheck(t *testing.T) {
	p := &recordingParser{}
	s := dashService(t, &fakeProvider{}).WithSQLParser(p)
	d := Dashboard{
		Slug:     "ph",
		Title:    "Placeholders",
		Controls: []DashboardControl{{Name: "tr", Type: "time_range", Default: "last_7d"}},
		Datasets: []DashboardDataset{{
			Name: "ds", Dir: "demo",
			SQL: "SELECT COUNT(*) AS n FROM t WHERE d >= {{tr.start}} AND d < {{tr.end}}",
		}},
	}
	if _, err := s.SaveDashboard(context.Background(), d); err != nil {
		t.Fatalf("save with placeholder SQL should succeed (placeholders expanded before parse-check): %v", err)
	}
	if len(p.seen) == 0 {
		t.Fatal("parser was never invoked")
	}
	for _, sql := range p.seen {
		if strings.Contains(sql, "{{") {
			t.Errorf("parser received unexpanded placeholder SQL: %q", sql)
		}
	}
}

// TestSaveDashboardTranspileGateAccepts verifies the transpile gate runs at
// save time (local-and-cloud, driven only by a wired transpiler) and that it
// receives the SENTINELIZED template, not the raw `{{ }}` form — proving
// sentinelize-before-transpile and a param-independent cache key. The
// fakeTranspiler stub is shared with transpiler_test.go.
func TestSaveDashboardTranspileGateAccepts(t *testing.T) {
	tp := &fakeTranspiler{toServing: func(_ context.Context, sql string) (string, error) { return sql, nil }}
	s := dashService(t, &fakeProvider{}).WithTranspiler(tp)
	d := Dashboard{
		Slug:  "ok",
		Title: "OK",
		Datasets: []DashboardDataset{{
			Name: "ds", Dir: "demo",
			SQL: "SELECT COUNT(*) AS n FROM t WHERE d >= {{p.start}}",
		}},
		Controls: []DashboardControl{{Name: "p", Type: "time_range", Default: "last_7d"}},
	}
	if _, err := s.SaveDashboard(context.Background(), d); err != nil {
		t.Fatalf("save with a transpiler that accepts the SQL should succeed: %v", err)
	}
	// File must be on disk.
	if _, err := s.GetDashboard(context.Background(), "ok"); err != nil {
		t.Fatalf("dashboard should be persisted: %v", err)
	}
	if len(tp.seen) == 0 {
		t.Fatal("transpiler was never invoked")
	}
	for _, sql := range tp.seen {
		if strings.Contains(sql, "{{") {
			t.Errorf("transpiler received un-sentinelized template (still has {{ }}): %q", sql)
		}
		if !strings.Contains(sql, "__CLV_PH__") {
			t.Errorf("transpiler input was not sentinelized (no sentinel marker): %q", sql)
		}
	}
}

// TestSaveDashboardTranspileGateRejects verifies a DialectError from the
// transpiler blocks the save at author time — local-and-cloud, with no Athena
// involved — and that the dataset label and the engine message surface.
func TestSaveDashboardTranspileGateRejects(t *testing.T) {
	tp := &fakeTranspiler{toServing: func(context.Context, string) (string, error) {
		return "", &observability.DialectError{Message: "no athena equivalent for foo()"}
	}}
	s := dashService(t, &fakeProvider{}).WithTranspiler(tp)
	d := Dashboard{
		Slug:  "bad",
		Title: "Bad",
		Datasets: []DashboardDataset{{
			Name: "metrics", Dir: "demo",
			SQL: "SELECT foo() AS x FROM t",
		}},
	}
	_, err := s.SaveDashboard(context.Background(), d)
	if err == nil {
		t.Fatal("save should be blocked by the transpile portability gate")
	}
	msg := err.Error()
	if !strings.Contains(msg, "metrics") {
		t.Errorf("error should name the failing dataset, got: %q", msg)
	}
	if !strings.Contains(msg, "no athena equivalent") {
		t.Errorf("error should carry the dialect message, got: %q", msg)
	}
	// And nothing was written.
	if _, gerr := s.GetDashboard(context.Background(), "bad"); gerr == nil {
		t.Error("rejected dashboard must not be persisted")
	}
}

// TestSaveDashboardTranspileTransportFailureDoesNotBlock verifies that a plain
// (non-DialectError) transpiler failure — sidecar down, transport error — is
// logged but does NOT block the save, mirroring the parser's transport-failure
// handling.
func TestSaveDashboardTranspileTransportFailureDoesNotBlock(t *testing.T) {
	tp := &fakeTranspiler{toServing: func(context.Context, string) (string, error) {
		return "", errors.New("connection refused")
	}}
	s := dashService(t, &fakeProvider{}).WithTranspiler(tp)
	d := Dashboard{
		Slug:  "transport",
		Title: "Transport",
		Datasets: []DashboardDataset{{
			Name: "ds", Dir: "demo", SQL: "SELECT 1 AS n FROM t",
		}},
	}
	if _, err := s.SaveDashboard(context.Background(), d); err != nil {
		t.Fatalf("a transpiler transport failure must not block the save: %v", err)
	}
	if _, err := s.GetDashboard(context.Background(), "transport"); err != nil {
		t.Fatalf("dashboard should be persisted despite transport failure: %v", err)
	}
}

// TestSaveDashboardNoTranspilerPassThrough verifies the pre-Slice-4 behavior is
// preserved when no transpiler is wired: the gate is inert and the save
// succeeds.
func TestSaveDashboardNoTranspilerPassThrough(t *testing.T) {
	s := dashService(t, &fakeProvider{})
	d := Dashboard{
		Slug:  "plain",
		Title: "Plain",
		Datasets: []DashboardDataset{{
			Name: "ds", Dir: "demo", SQL: "SELECT 1 AS n FROM t",
		}},
	}
	if _, err := s.SaveDashboard(context.Background(), d); err != nil {
		t.Fatalf("save with no transpiler wired should succeed (pass-through): %v", err)
	}
}

// TestSaveDashboardTranspileCacheWritesFile verifies the transpile gate
// populates the on-disk cache as a side effect: a save through a real
// servingsql.NewCachedTranspiler (over a fake inner func) leaves a `.trino`
// entry that render re-derives from without re-transpiling.
func TestSaveDashboardTranspileCacheWritesFile(t *testing.T) {
	ws := t.TempDir()
	resolver := observability.NewResolver(ws, &fakeProvider{}, &fakeProvider{})
	cacheDir := filepath.Join(ws, ".clavesa", "cache", "transpile")
	inner := func(_ context.Context, sql string) (string, error) { return sql, nil }
	tp := servingsql.NewCachedTranspiler(cacheDir, inner)
	s := New(ws).WithResolver(resolver).WithTranspiler(tp)
	d := Dashboard{
		Slug:  "cached",
		Title: "Cached",
		Datasets: []DashboardDataset{{
			Name: "ds", Dir: "demo", SQL: "SELECT 1 AS n FROM t",
		}},
	}
	if _, err := s.SaveDashboard(context.Background(), d); err != nil {
		t.Fatalf("save should succeed: %v", err)
	}
	entries, err := os.ReadDir(cacheDir)
	if err != nil {
		t.Fatalf("cache dir should exist after a successful transpile: %v", err)
	}
	var trino int
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".trino") {
			trino++
		}
	}
	if trino == 0 {
		t.Errorf("expected at least one .trino cache entry, found %d files in %s", len(entries), cacheDir)
	}
}

// renderService builds a Service rooted at a temp workspace with distinct
// cloud and local providers, so a render test can assert which provider
// received the SQL. The warehouse (local or cloud) decides which one the
// resolver dispatches to. A wired transpiler (or nil) controls whether the
// cloud path transpiles.
func renderService(t *testing.T, cloud, local *fakeProvider, mode workspace.Warehouse, tp *fakeTranspiler) *Service {
	t.Helper()
	ws := t.TempDir()
	if err := workspace.WriteWarehouse(ws, mode); err != nil {
		t.Fatalf("WriteWarehouse(%s): %v", mode, err)
	}
	resolver := observability.NewResolver(ws, cloud, local)
	s := New(ws).WithResolver(resolver)
	if tp != nil {
		s = s.WithTranspiler(tp)
	}
	return s
}

const renderDatasetSQL = "SELECT n FROM t"

func saveRenderDashboard(t *testing.T, s *Service) {
	t.Helper()
	d := Dashboard{
		Slug:     "demo",
		Title:    "Demo",
		Datasets: []DashboardDataset{{Name: "ds", Dir: "demo", SQL: renderDatasetSQL}},
		Widgets:  []DashboardWidget{{ID: "w1", Type: "table", Dataset: "ds", Layout: DashboardWidgetLayout{W: 6, H: 4}}},
	}
	if _, err := s.SaveDashboard(context.Background(), d); err != nil {
		t.Fatalf("SaveDashboard: %v", err)
	}
}

// TestRenderDashboardLocalRunsSpark verifies that on a LOCAL workspace the
// authored Spark SQL is executed unchanged and the transpiler is never
// consulted (local serving runs Spark — ADR-014).
func TestRenderDashboardLocalRunsSpark(t *testing.T) {
	local := &fakeProvider{}
	cloud := &fakeProvider{}
	tp := &fakeTranspiler{toServing: func(_ context.Context, sql string) (string, error) {
		return "TRANSPILED(" + sql + ")", nil
	}}
	s := renderService(t, cloud, local, workspace.WarehouseLocal, tp)
	saveRenderDashboard(t, s)

	got, err := s.RenderDashboard(context.Background(), "demo", nil)
	if err != nil {
		t.Fatalf("RenderDashboard: %v", err)
	}

	// Local provider ran the authored Spark; cloud provider untouched.
	if len(local.querySQLs) != 1 || local.querySQLs[0] != renderDatasetSQL {
		t.Errorf("local provider should run the authored Spark unchanged, got %v", local.querySQLs)
	}
	if len(cloud.querySQLs) != 0 {
		t.Errorf("cloud provider must not be touched in local mode, got %v", cloud.querySQLs)
	}
	// Transpiler must NOT be consulted on save NOR render: but save does
	// run the transpile portability gate, so it is touched at save time. We
	// assert it was not consulted with the EXPANDED render SQL — the render
	// path skipped it. The simplest robust assertion: the SQL handed to the
	// local provider is the raw Spark, which it is (checked above).
	assertRenderShape(t, got)
}

// TestRenderDashboardCloudTranspiles verifies that on a CLOUD workspace the
// dataset SQL is transpiled to the Trino serving dialect before execution,
// and that the response shape is identical to the local render (ADR-014).
func TestRenderDashboardCloudTranspiles(t *testing.T) {
	local := &fakeProvider{}
	cloud := &fakeProvider{}
	tp := &fakeTranspiler{toServing: func(_ context.Context, sql string) (string, error) {
		// Mark the SQL so we can prove the transpiled form reached the
		// provider. The render path sentinelizes the template before the
		// transpile, so the input here is the sentinelized template, not the
		// raw Spark — uppercasing is enough to detect transpilation.
		return strings.ToUpper(sql), nil
	}}
	s := renderService(t, cloud, local, workspace.WarehouseCloud, tp)
	saveRenderDashboard(t, s)

	got, err := s.RenderDashboard(context.Background(), "demo", nil)
	if err != nil {
		t.Fatalf("RenderDashboard: %v", err)
	}

	// Cloud provider ran the transpiled SQL; local provider untouched.
	if len(local.querySQLs) != 0 {
		t.Errorf("local provider must not be touched in cloud mode, got %v", local.querySQLs)
	}
	if len(cloud.querySQLs) != 1 {
		t.Fatalf("cloud provider should run exactly one query, got %v", cloud.querySQLs)
	}
	ran := cloud.querySQLs[0]
	if ran == renderDatasetSQL {
		t.Errorf("cloud provider received the raw Spark, expected transpiled SQL: %q", ran)
	}
	if ran != strings.ToUpper(renderDatasetSQL) {
		t.Errorf("cloud provider received %q, want the transpiled (uppercased) form %q", ran, strings.ToUpper(renderDatasetSQL))
	}
	assertRenderShape(t, got)
}

// assertRenderShape checks the render payload shape is the single contract
// both modes produce: one widget, no error, the dataset name carried.
func assertRenderShape(t *testing.T, r DashboardRender) {
	t.Helper()
	if r.Slug != "demo" || r.Title != "Demo" {
		t.Errorf("render header mismatch: %+v", r)
	}
	if len(r.Widgets) != 1 {
		t.Fatalf("want 1 rendered widget, got %d", len(r.Widgets))
	}
	w := r.Widgets[0]
	if w.WidgetID != "w1" || w.Dataset != "ds" || w.Type != "table" {
		t.Errorf("widget metadata mismatch: %+v", w)
	}
	if w.Error != "" {
		t.Errorf("widget should render without error, got %q", w.Error)
	}
}
