package service

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/vesahyp/clavesa/internal/observability"
	"github.com/vesahyp/clavesa/internal/workspace"
)

// snapshotWorkspace is a local-warehouse workspace with a local hosted
// block; hosted adds keys to it ("snapshot": true).
func snapshotWorkspace(t *testing.T, hosted string) string {
	t.Helper()
	ws := t.TempDir()
	block := `{"url":"https://ui.clavesa.dev","kind":"local","publisher_role_arn":"arn:aws:iam::111122223333:role/clavesa-ui-publisher","data_bucket":"clavesa-ui-data-111122223333","region":"eu-north-1"` + hosted + `}`
	write := func(rel, body string) {
		p := filepath.Join(ws, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("clavesa.json", `{"name":"site-traffic","cloud":"aws","version":1,"catalog":"clavesa_site","hosted":`+block+`}`)
	write(".clavesa/dashboards/runs.json", `{"slug":"runs","title":"Runs","datasets":[{"name":"n","dir":"traffic","sql":"SELECT COUNT(*) AS n FROM clavesa_site_system__pipelines.runs"}],"widgets":[]}`)
	if err := workspace.WriteWarehouse(ws, workspace.WarehouseLocal); err != nil {
		t.Fatal(err)
	}
	return ws
}

// snapProvider is fakeProvider with a Snapshots answer.
type snapProvider struct{ *fakeProvider }

func (p snapProvider) Snapshots(context.Context, observability.SnapshotsQuery) (*observability.SnapshotsResult, error) {
	n := int64(7)
	return &observability.SnapshotsResult{LatestRecordCount: &n}, nil
}

func snapshotService(ws string, catalog CatalogSnapshotFunc) (*Service, *fakeProvider) {
	local := &fakeProvider{queryRes: &observability.QueryResult{Columns: []observability.SampleTableColumn{{Name: "n"}}, Rows: [][]string{{"12"}}}}
	return New(ws).WithResolver(observability.NewResolver(ws, &fakeProvider{}, snapProvider{local})).WithCatalogSnapshot(catalog), local
}

func catalogWithPath(ws string) CatalogSnapshotFunc {
	return func(context.Context) (json.RawMessage, []CatalogTableRef, error) {
		body := `{"tables":[{"database":"clavesa_site__traffic","name":"daily","dir":"traffic","location":"` + filepath.Join(ws, ".clavesa/warehouse/daily") + `","note":"` + filepath.Join(ws, "traffic") + `"}]}`
		return json.RawMessage(body), []CatalogTableRef{{Database: "clavesa_site__traffic", Table: "daily", Dir: "traffic"}}, nil
	}
}

// Finding 1: an existing hosted block with no "snapshot" publishes none.
func TestDrillSnapshotIsOptIn(t *testing.T) {
	ws := snapshotWorkspace(t, "")
	svc, _ := snapshotService(ws, catalogWithPath(ws))
	if snap := svc.drillSnapshot(context.Background(), time.Now()); snap != nil {
		t.Errorf("snapshot without hosted.snapshot: %+v", snap)
	}
	sum := &WorkspaceSummary{Name: "site-traffic", Kind: "local"}
	if d := svc.SummaryDrill(context.Background(), sum); d.Snapshot != nil {
		t.Errorf("drill carries a snapshot without hosted.snapshot")
	}
}

// ADR-045: the drill tree carries the maps of region_map widgets, so the
// hosted UI can draw them. v2.34.7 dropped them at publish.
func TestSummaryDrillCarriesMaps(t *testing.T) {
	ws := snapshotWorkspace(t, "")
	p := filepath.Join(ws, DashboardMapsDir, "areas.geojson")
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	body := `{"type":"FeatureCollection","features":[]}`
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	svc, _ := snapshotService(ws, catalogWithPath(ws))
	d := svc.SummaryDrill(context.Background(), &WorkspaceSummary{Name: "site-traffic", Kind: "local"})
	if got := d.Tree[DashboardMapsDir+"/areas.geojson"]; got != body {
		t.Errorf("drill tree map = %q, want the file; keys %v", got, keysOf(d.Tree))
	}
}

func keysOf(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

// The snapshot publishes the dashboard values (widget results).
func TestDrillSnapshotPublishesWidgets(t *testing.T) {
	ws := snapshotWorkspace(t, `,"snapshot":true`)
	svc, _ := snapshotService(ws, catalogWithPath(ws))
	snap := svc.drillSnapshot(context.Background(), time.Now())
	if snap == nil || len(snap.Catalog) == 0 || len(snap.Widgets) == 0 {
		t.Fatalf("snapshot: %+v", snap)
	}
}

// ADR-045: the datasets of headline widgets run first, across dashboards,
// so a snapshot that runs out of time leaves out the others.
func TestDrillSnapshotHeadlinesFirst(t *testing.T) {
	ws := snapshotWorkspace(t, `,"snapshot":true`)
	// "zzz" sorts after "runs", so without the rule its dataset runs last.
	spec := `{"slug":"zzz","title":"Z","datasets":[{"name":"plain","dir":"traffic","sql":"SELECT 1 AS plain_sql"},{"name":"head","dir":"traffic","sql":"SELECT 2 AS headline_sql"}],` +
		`"widgets":[{"id":"h","type":"big_number","title":"H","dataset":"head","value_field":"x","headline":true,"layout":{"x":0,"y":0,"w":6,"h":2}},` +
		`{"id":"p","type":"big_number","title":"P","dataset":"plain","value_field":"x","layout":{"x":6,"y":0,"w":6,"h":2}}]}`
	if err := os.WriteFile(filepath.Join(ws, ".clavesa/dashboards/zzz.json"), []byte(spec), 0o644); err != nil {
		t.Fatal(err)
	}
	svc, local := snapshotService(ws, catalogWithPath(ws))
	if snap := svc.drillSnapshot(context.Background(), time.Now()); snap == nil || len(snap.Widgets) != 3 {
		t.Fatalf("snapshot: %+v", snap)
	}
	first := -1
	for i, q := range local.querySQLs {
		if strings.Contains(q, "_sql") || strings.Contains(q, "pipelines.runs") {
			first = i
			break
		}
	}
	if first < 0 || !strings.Contains(local.querySQLs[first], "headline_sql") {
		t.Errorf("first dataset query = %q, want the headline's; all: %q", local.querySQLs[max(first, 0)], local.querySQLs)
	}
}

// pickProvider answers the option query with three sites and any other
// query with its own SQL, so a test sees which value a result is for.
type pickProvider struct{ *fakeProvider }

func (p pickProvider) Query(ctx context.Context, q observability.QueryQuery) (*observability.QueryResult, error) {
	if _, err := p.fakeProvider.Query(ctx, q); err != nil {
		return nil, err
	}
	rows := [][]string{{q.SQL}}
	if strings.Contains(q.SQL, "DISTINCT site") {
		rows = [][]string{{"a"}, {"b"}, {"c"}}
	}
	return &observability.QueryResult{Columns: []observability.SampleTableColumn{{Name: "v"}}, Rows: rows}, nil
}

// A select control's option list is published, and each dataset that reads
// it has a result per option value; a value with no stored result gives
// none, never the default's.
func TestDrillSnapshotPublishesPicks(t *testing.T) {
	ws := snapshotWorkspace(t, `,"snapshot":true`)
	const steps, all, opts = "SELECT n FROM f WHERE site = {{site}} AND kind = {{kind}}", "SELECT n FROM f", "SELECT DISTINCT site FROM f"
	spec := `{"slug":"runs","title":"R","datasets":[{"name":"steps","dir":"d","sql":"` + steps + `"},{"name":"all","dir":"d","sql":"` + all + `"}],"widgets":[],` +
		`"controls":[{"name":"site","type":"select","default":"b","dir":"d","sql":"` + opts + `"},{"name":"kind","type":"select","options":["x","y"]}]}`
	if err := os.WriteFile(filepath.Join(ws, ".clavesa/dashboards/runs.json"), []byte(spec), 0o644); err != nil {
		t.Fatal(err)
	}
	local := &fakeProvider{}
	svc := New(ws).WithResolver(observability.NewResolver(ws, &fakeProvider{}, pickProvider{local}))
	snap := svc.drillSnapshot(context.Background(), time.Now())
	if snap == nil {
		t.Fatal("no snapshot")
	}
	// The option list, the two defaults, and a and c for site, y for kind.
	if len(local.querySQLs) != 6 {
		t.Errorf("%d queries, want 6: %q", len(local.querySQLs), local.querySQLs)
	}
	if snap.Widgets[DashboardWidgetKey("d", opts)] != nil {
		t.Error("the option list is among the widgets, where an older hosted server reads it")
	}
	if res := snap.StoredResult("d", opts, nil); res == nil || len(res.Rows) != 3 {
		t.Errorf("option list = %+v; notes %v", res, snap.Notes)
	}
	for _, c := range []struct{ site, kind string }{{"a", "x"}, {"b", "x"}, {"c", "x"}, {"b", "y"}} {
		res := snap.StoredResult("d", steps, map[string]string{"site": c.site, "kind": c.kind})
		if res == nil || !strings.Contains(res.Rows[0][0], "'"+c.site+"'") || !strings.Contains(res.Rows[0][0], "'"+c.kind+"'") {
			t.Errorf("site %s kind %s = %+v", c.site, c.kind, res)
		}
	}
	for _, p := range []map[string]string{{"site": "zz", "kind": "x"}, {"site": "a", "kind": "y"}} {
		if res := snap.StoredResult("d", steps, p); res != nil {
			t.Errorf("%v has no published result, got %+v", p, res)
		}
	}
	// A dataset that reads no control ignores the params.
	if snap.StoredResult("d", all, map[string]string{"site": "a", "kind": "y"}) == nil {
		t.Error("a dataset without placeholders has no result under a pick")
	}
}

// Two select controls with no default: each is varied with the other at its
// first value.
func TestDrillSnapshotPicksWithoutDefaults(t *testing.T) {
	ws := snapshotWorkspace(t, `,"snapshot":true`)
	const sql = "SELECT n FROM f WHERE site = {{s1}} AND kind = {{s2}}"
	spec := `{"slug":"runs","title":"R","datasets":[{"name":"n","dir":"d","sql":"` + sql + `"}],"widgets":[],` +
		`"controls":[{"name":"s1","type":"select","dir":"d","sql":"SELECT DISTINCT site FROM f"},{"name":"s2","type":"select","dir":"d","sql":"SELECT DISTINCT site FROM g"}]}`
	if err := os.WriteFile(filepath.Join(ws, ".clavesa/dashboards/runs.json"), []byte(spec), 0o644); err != nil {
		t.Fatal(err)
	}
	svc := New(ws).WithResolver(observability.NewResolver(ws, &fakeProvider{}, pickProvider{&fakeProvider{}}))
	snap := svc.drillSnapshot(context.Background(), time.Now())
	if len(snap.Picks) != 5 || len(snap.Widgets) != 0 || len(snap.Options) != 2 {
		t.Errorf("%d picks, %d widgets, %d option lists, want 5, 0, 2; notes %v", len(snap.Picks), len(snap.Widgets), len(snap.Options), snap.Notes)
	}
	if snap.StoredResult("d", sql, map[string]string{"s1": "c", "s2": "a"}) == nil {
		t.Error("no result for s1 = c with s2 at its first value")
	}
}

// Finding 3: the snapshot has its own time; a slow part is left out with
// a note, and the publish still goes, with a live upload context.
func TestDrillSnapshotBudget(t *testing.T) {
	prev := SnapshotBudget
	SnapshotBudget = 50 * time.Millisecond
	t.Cleanup(func() { SnapshotBudget = prev })
	ws := snapshotWorkspace(t, `,"snapshot":true`)
	slow := func(ctx context.Context) (json.RawMessage, []CatalogTableRef, error) {
		<-ctx.Done()
		return nil, nil, ctx.Err()
	}
	svc, _ := snapshotService(ws, slow)
	start := time.Now()
	snap := svc.drillSnapshot(context.Background(), time.Now())
	if time.Since(start) > 2*time.Second {
		t.Fatalf("the snapshot took %v, over its budget", time.Since(start))
	}
	if snap == nil || len(snap.Catalog) != 0 || !strings.Contains(strings.Join(snap.Notes, "|"), "out of its time") {
		t.Errorf("snapshot = %+v, want no catalog and a note that time ran out", snap)
	}

	// The upload has its own context: a summary whose context is spent
	// is still published.
	put := &fakePutter{}
	var putCtxErr error = context.Canceled
	prevPut := newSummaryPutter
	newSummaryPutter = func(ctx context.Context, _, _ string, _ HostedWellKnown) (SummaryPutter, error) {
		putCtxErr = ctx.Err()
		return put, nil
	}
	t.Cleanup(func() { newSummaryPutter = prevPut })
	spent, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := svc.PublishSummary(spent, &WorkspaceSummary{Name: "site-traffic", Kind: "local", GeneratedAt: "2026-11-17T04:00:00Z"}); err != nil {
		t.Fatalf("publish with a spent context: %v", err)
	}
	if putCtxErr != nil || !strings.Contains(string(put.body), `"site-traffic"`) {
		t.Errorf("upload context err %v, body %q", putCtxErr, put.body)
	}
}

// Finding 4: no path on the Mac in what is published.
func TestDrillSnapshotNoMacPaths(t *testing.T) {
	ws := snapshotWorkspace(t, `,"snapshot":true`)
	svc, _ := snapshotService(ws, catalogWithPath(ws))
	snap := svc.drillSnapshot(context.Background(), time.Now())
	if snap == nil || strings.Contains(string(snap.Catalog), ws) || strings.Contains(string(snap.Catalog), "location") {
		t.Fatalf("catalog = %s, want no location and no workspace path", snap.Catalog)
	}
	if !strings.Contains(string(snap.Catalog), `"note":"traffic"`) {
		t.Errorf("a path under the workspace was not made relative: %s", snap.Catalog)
	}

	// The publish drops a snapshot that still names the workspace root.
	put := &fakePutter{}
	prevPut := newSummaryPutter
	newSummaryPutter = func(context.Context, string, string, HostedWellKnown) (SummaryPutter, error) { return put, nil }
	t.Cleanup(func() { newSummaryPutter = prevPut })
	abs, _ := filepath.Abs(ws)
	sum := &WorkspaceSummary{Name: "site-traffic", Kind: "local", Drill: &SummaryDrill{
		Pipelines: map[string]PipelineDrill{},
		Snapshot:  &DrillSnapshot{Notes: []string{"see " + abs}},
	}}
	if _, err := svc.PublishSummary(context.Background(), sum); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(put.body), abs) || strings.Contains(string(put.body), `"snapshot"`) {
		t.Errorf("published body names the workspace path: %s", put.body)
	}
}

// Re-running enable keeps, unless --snapshot or --no-snapshot is given,
// the snapshot switch.
func TestEnableHostedKeepsChoices(t *testing.T) {
	prev := &workspace.Hosted{Snapshot: true}
	h := &workspace.Hosted{}
	keepHostedChoices(prev, h, HostedInput{})
	if !h.Snapshot {
		t.Errorf("kept %+v", h)
	}
	off := false
	h = &workspace.Hosted{}
	keepHostedChoices(prev, h, HostedInput{Snapshot: &off})
	if h.Snapshot {
		t.Errorf("--no-snapshot: %+v", h)
	}
}
