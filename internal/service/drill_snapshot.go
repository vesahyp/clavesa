package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/vesahyp/clavesa/internal/observability"
	"github.com/vesahyp/clavesa/internal/workspace"
)

// DrillSnapshot is what a local-warehouse workspace publishes beyond its
// runs (ADR-036): the catalog listing, each table's newest snapshots and
// each dashboard dataset's result with its controls' defaults. The hosted
// Lambda answers the Catalog and Dashboards pages from it and runs no
// SQL for the workspace.
type DrillSnapshot struct {
	// At is when the snapshot was taken (RFC 3339, UTC).
	At string `json:"at"`
	// Catalog is the GET /workspace/tables body as the Mac answers it.
	Catalog json.RawMessage `json:"catalog,omitempty"`
	// Snapshots is each table's newest SnapshotLimit Delta snapshots,
	// keyed by "<database>.<table>".
	Snapshots map[string]*observability.SnapshotsResult `json:"snapshots,omitempty"`
	// Samples is the first DrillSampleRows rows of each output table, in the
	// body GET /data/table gives, keyed by "<database>.<table>" (ADR-046
	// point 4). The size in bytes and the row count of each table are in
	// Catalog (size_bytes, row_count).
	Samples map[string]*observability.SampleTableResult `json:"samples,omitempty"`
	// Widgets is each dashboard dataset's result, keyed by
	// DashboardWidgetKey(dir, dataset SQL).
	Widgets map[string]*observability.QueryResult `json:"widgets,omitempty"`
	// Segments is each segment source's session rows (ADR-037), keyed
	// as Widgets. They are kept apart from Widgets so that no dashboard
	// query serves them, and the hosted server drops them from the
	// summary it serves (hosted.ServedSummary sends no drill).
	Segments map[string]*observability.QueryResult `json:"segments,omitempty"`
	// Events is each event source's extract (ADR-038), with the extract
	// rules applied on the Mac. Dropped from the served summary like
	// Segments.
	Events []EventExtract `json:"events,omitempty"`
	// Notes say what was left out and why.
	Notes []string `json:"notes,omitempty"`
}

// SnapshotLimit is how many snapshots per table the drill keeps, the
// number the Catalog page asks for.
const SnapshotLimit = 20

// DashboardWidgetKey is the key of a dataset's stored result: its pipeline
// dir and its SQL as the spec stores it (with {{control}} placeholders),
// so a phone whose control defaults resolve to another day still finds
// the Mac's result.
func DashboardWidgetKey(dir, sql string) string {
	sum := sha256.Sum256([]byte(dir + "\n" + strings.TrimSpace(sql)))
	return hex.EncodeToString(sum[:])
}

// CatalogTableRef is one table of a catalog snapshot, for its snapshots.
type CatalogTableRef struct {
	Database string
	Table    string
	Dir      string
	// Output is true for a table a pipeline node writes, false for the
	// workspace's own system tables (runs, node runs and the like), whose
	// rows are not sampled.
	Output bool
}

// CatalogSnapshotFunc returns the catalog listing (the GET
// /workspace/tables body) and its tables. The catalog code lives in the
// api package, which this package cannot import; wsdeps wires it.
type CatalogSnapshotFunc func(ctx context.Context) (json.RawMessage, []CatalogTableRef, error)

// WithCatalogSnapshot sets how the drill reads the catalog listing.
func (s *Service) WithCatalogSnapshot(fn CatalogSnapshotFunc) *Service {
	s.catalogSnapshotFn = fn
	return s
}

// SnapshotBudget bounds the snapshot's time, apart from the summary's:
// what is not done by then is left out with a note, and the summary is
// published anyway (slice 5 review, finding 3). 60 s: on a local
// warehouse each dataset is a Spark query of a few seconds, and 15 s
// covered the catalog and one dashboard at most, so a segment source
// (ADR-037) was never reached. 180 s since 2026-12-20 (ADR-045): a site
// workspace with three dashboards over two pipelines ran out at 60 s and
// left two headline datasets out. A var for tests.
var SnapshotBudget = 180 * time.Second

// drillSnapshot builds the snapshot of a local-warehouse workspace, or nil
// when the workspace has not turned it on (hosted.snapshot, ADR-036: off
// unless set). Each part that fails or runs out of time is left
// out with a note; the publish never fails here.
func (s *Service) drillSnapshot(ctx context.Context, now time.Time) *DrillSnapshot {
	m, _ := workspace.Load(s.workspace)
	if m == nil || m.Hosted == nil || !m.Hosted.Snapshot {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), SnapshotBudget)
	defer cancel()
	snap := &DrillSnapshot{At: now.UTC().Format(time.RFC3339)}
	outOfTime := func(what string) bool {
		if ctx.Err() == nil {
			return false
		}
		snap.Notes = append(snap.Notes, what+" left out: the snapshot ran out of its time")
		return true
	}

	var tables []CatalogTableRef
	if s.catalogSnapshotFn != nil && !outOfTime("the catalog") {
		cat, refs, err := s.catalogSnapshotFn(ctx)
		if err != nil {
			snap.Notes = append(snap.Notes, "catalog not published: "+err.Error())
		} else if cat, err = scrubPaths(cat, s.workspace); err != nil {
			snap.Notes = append(snap.Notes, "catalog not published: "+err.Error())
		} else {
			snap.Catalog, tables = cat, refs
		}
	}
	if len(tables) > 0 && s.dashResolver != nil {
		if prov, err := s.dashResolver.ForWarehouse(workspace.WarehouseLocal); err == nil {
			snap.Snapshots = map[string]*observability.SnapshotsResult{}
			for _, t := range tables {
				if outOfTime("table snapshots") {
					break
				}
				res, err := prov.Snapshots(ctx, observability.SnapshotsQuery{Database: t.Database, Table: t.Table, PipelineDir: t.Dir, Limit: SnapshotLimit})
				if err != nil || res == nil {
					continue
				}
				snap.Snapshots[t.Database+"."+t.Table] = res
			}
		}
	}

	s.snapshotDashboards(ctx, snap, now, outOfTime)
	// Event sources (ADR-038) last: the dashboards and table snapshots
	// were published before them and keep their time, and at the cap the
	// oldest events go first (marshalWithinCap).
	if len(tables) > 0 && !outOfTime("segment events") {
		ex, notes, err := s.BuildEventExtracts(ctx)
		snap.Notes = append(snap.Notes, notes...)
		if err != nil {
			snap.Notes = append(snap.Notes, "segment events not published: "+err.Error())
		} else {
			snap.Events = ex
		}
	}
	// The sample rows of the output tables come last: a slow sample never
	// pushes a dashboard widget or an event extract out (ADR-046).
	if len(tables) > 0 {
		s.snapshotSamples(ctx, snap, tables, outOfTime)
	}
	return snap
}

// DrillSampleRows is how many rows of each output table the snapshot keeps
// (ADR-046 point 4).
const DrillSampleRows = 20

// snapshotSamples adds the first rows of each output table to snap, through
// the provider call the local table page uses (GET /data/table). A table
// whose rows name the workspace root on the Mac is left out with a note, so
// no path leaves the Mac.
func (s *Service) snapshotSamples(ctx context.Context, snap *DrillSnapshot, tables []CatalogTableRef, outOfTime func(string) bool) {
	if s.dashResolver == nil {
		return
	}
	prov, err := s.dashResolver.ForWarehouse(workspace.WarehouseLocal)
	if err != nil {
		return
	}
	abs, _ := filepath.Abs(s.workspace)
	for _, t := range tables {
		if !t.Output {
			continue
		}
		if outOfTime("sample rows of " + t.Database + "." + t.Table) {
			return
		}
		res, err := prov.SampleTable(ctx, observability.SampleTableQuery{Database: t.Database, Table: t.Table, PipelineDir: t.Dir, Limit: DrillSampleRows})
		if err != nil || res == nil {
			snap.Notes = append(snap.Notes, fmt.Sprintf("sample rows of %s.%s not published: the read failed", t.Database, t.Table))
			continue
		}
		if b, err := json.Marshal(res); err != nil || (abs != "" && strings.Contains(string(b), abs)) {
			snap.Notes = append(snap.Notes, fmt.Sprintf("sample rows of %s.%s left out: they name a path on this machine", t.Database, t.Table))
			continue
		}
		if snap.Samples == nil {
			snap.Samples = map[string]*observability.SampleTableResult{}
		}
		snap.Samples[t.Database+"."+t.Table] = res
	}
}

// snapshotDashboards adds each dashboard dataset's result to snap. The
// datasets of headline widgets (ADR-045) go first, across all dashboards,
// so a snapshot that runs out of time leaves out the others.
func (s *Service) snapshotDashboards(ctx context.Context, snap *DrillSnapshot, now time.Time, outOfTime func(string) bool) {
	list, err := s.ListDashboards(ctx)
	if err != nil {
		snap.Notes = append(snap.Notes, "dashboards not published: "+err.Error())
		return
	}
	type job struct {
		slug   string
		d      Dashboard
		ds     DashboardDataset
		params map[string]string
	}
	var first, rest []job
	for _, sum := range list {
		d, err := s.GetDashboard(ctx, sum.Slug)
		if err != nil {
			continue
		}
		params := map[string]string{}
		resolveControlDefaults(d.Controls, d.Datasets, params, now)
		headline := map[string]bool{}
		for _, w := range d.Widgets {
			if w.Headline {
				headline[w.Dataset] = true
			}
		}
		for _, ds := range d.Datasets {
			j := job{slug: sum.Slug, d: d, ds: ds, params: params}
			if headline[ds.Name] {
				first = append(first, j)
			} else {
				rest = append(rest, j)
			}
		}
	}
	for _, j := range append(first, rest...) {
		ds := j.ds
		if outOfTime(fmt.Sprintf("dashboard %s dataset %s", j.slug, ds.Name)) {
			return
		}
		expanded, err := expandPlaceholders(ds.SQL, j.params)
		if err != nil {
			snap.Notes = append(snap.Notes, fmt.Sprintf("dashboard %s dataset %s: %v", j.slug, ds.Name, err))
			continue
		}
		// The segment source (ADR-037) keeps its session rows, up to
		// SegmentSnapshotRows; a widget result keeps DrillWidgetRows.
		isSegments := j.d.Segments != nil && j.d.Segments.Dataset == ds.Name
		maxRows := DrillWidgetRows
		if isSegments {
			maxRows = SegmentSnapshotRows
		}
		res, err := s.Query(ctx, expanded, QueryOptions{Dir: ds.Dir, MaxRows: maxRows})
		if err != nil {
			snap.Notes = append(snap.Notes, fmt.Sprintf("dashboard %s dataset %s: %v", j.slug, ds.Name, err))
			continue
		}
		if isSegments {
			if snap.Segments == nil {
				snap.Segments = map[string]*observability.QueryResult{}
			}
			snap.Segments[DashboardWidgetKey(ds.Dir, ds.SQL)] = res
			continue
		}
		if snap.Widgets == nil {
			snap.Widgets = map[string]*observability.QueryResult{}
		}
		snap.Widgets[DashboardWidgetKey(ds.Dir, ds.SQL)] = res
	}
}

// scrubPaths removes paths on the Mac from a catalog listing (slice 5
// review, finding 4): every "location" is dropped, and any other string
// under the workspace root becomes workspace-relative.
func scrubPaths(body json.RawMessage, root string) (json.RawMessage, error) {
	var v any
	if err := json.Unmarshal(body, &v); err != nil {
		return nil, err
	}
	abs, _ := filepath.Abs(root)
	var walk func(any) any
	walk = func(x any) any {
		switch t := x.(type) {
		case map[string]any:
			delete(t, "location")
			for k, e := range t {
				t[k] = walk(e)
			}
			return t
		case []any:
			for i, e := range t {
				t[i] = walk(e)
			}
			return t
		case string:
			for _, r := range []string{abs, root} {
				if r != "" && strings.HasPrefix(t, r) {
					return strings.TrimPrefix(strings.TrimPrefix(t, r), string(filepath.Separator))
				}
			}
			return t
		}
		return x
	}
	return json.Marshal(walk(v))
}

// DrillWidgetRows caps each stored widget result, the hosted row cap.
const DrillWidgetRows = 1000
