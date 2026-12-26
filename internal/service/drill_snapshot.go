package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vesahyp/clavesa/internal/dashboardsql"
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
	// WidgetPicks is the select values each result in Widgets was computed
	// with, for the datasets that read a select control; same keys.
	WidgetPicks map[string]map[string]string `json:"widget_picks,omitempty"`
	// Options is each select control's option list, keyed as Widgets by the
	// control's dir and SQL. Not in Widgets: a hosted server from before
	// Picks would then list values it answers with the default's result.
	Options map[string]*observability.QueryResult `json:"options,omitempty"`
	// Picks is each dataset's result for the other values of its select
	// controls, keyed by DashboardPickKey. One control is varied at a time,
	// the others at their default.
	Picks map[string]*observability.QueryResult `json:"picks,omitempty"`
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
	// incomplete is the notes about parts that failed or ran out of time,
	// not those a fixed cap leaves out: the publish reports them
	// (PublishResult.Incomplete).
	incomplete []string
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

// SelectPicks returns the params of select controls that sql reads. Only a
// time_range param has a dot in its name (<name>.start, <name>.end), and a
// control name cannot hold one.
func SelectPicks(sql string, params map[string]string) map[string]string {
	out := map[string]string{}
	for _, m := range dashboardsql.PlaceholderRE.FindAllStringSubmatch(sql, -1) {
		if v, ok := params[m[1]]; ok && !strings.Contains(m[1], ".") {
			out[m[1]] = v
		}
	}
	return out
}

// DashboardPickKey is the key of a dataset's stored result for picks.
func DashboardPickKey(dir, sql string, picks map[string]string) string {
	b, _ := json.Marshal(picks) // sorted keys
	sum := sha256.Sum256([]byte(DashboardWidgetKey(dir, sql) + "\n" + string(b)))
	return hex.EncodeToString(sum[:])
}

// StoredResult is the published result of a dashboard query, or nil when
// none is stored for it. A select value the Mac did not publish has none:
// the default's numbers are never given under another value's name. A time
// range is not compared: its result is the default period's (ADR-036).
func (d *DrillSnapshot) StoredResult(dir, sql string, params map[string]string) *observability.QueryResult {
	key := DashboardWidgetKey(dir, sql)
	picks := SelectPicks(sql, params)
	// A snapshot from before WidgetPicks does not say what its results were
	// computed with: it answers as it did then.
	if stored, known := d.WidgetPicks[key]; !known || len(picks) == 0 || maps.Equal(stored, picks) {
		if res := d.Widgets[key]; res != nil {
			return res
		}
		return d.Options[key]
	}
	return d.Picks[DashboardPickKey(dir, sql, picks)]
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

// The snapshot's time, apart from the summary's: SnapshotBudget for the
// start of Spark and the parts before the dashboards, and SnapshotQueryBudget
// more for each dashboard query and table sample, so the limit fits the
// workspace (2026-12-26: a fixed 180 s was too short for 127 queries on a
// loaded Mac). It only stops a run that hangs. What is not done by then is
// left out, the rest is published anyway (slice 5 review, finding 3), and the
// publish reports itself incomplete. Vars for tests.
var (
	SnapshotBudget      = 180 * time.Second
	SnapshotQueryBudget = 10 * time.Second
)

// snapshotWorkers is how many of the snapshot's queries run at once, on the
// one warm Spark worker. A var for tests.
var snapshotWorkers = 4

// snapshotRun is one build of a snapshot: its context, whose time grows with
// the queries it is given, and what it could not publish.
type snapshotRun struct {
	ctx      context.Context
	snap     *DrillSnapshot
	deadline time.Time
	timer    *time.Timer
}

// allow gives the run the time of n more queries.
func (r *snapshotRun) allow(n int) {
	r.deadline = r.deadline.Add(time.Duration(n) * SnapshotQueryBudget)
	r.timer.Reset(time.Until(r.deadline))
}

// note records what the snapshot leaves out by design.
func (r *snapshotRun) note(msg string) { r.snap.Notes = append(r.snap.Notes, msg) }

// fail records what should have been published and was not.
func (r *snapshotRun) fail(msg string) {
	r.note(msg)
	r.snap.incomplete = append(r.snap.incomplete, msg)
}

func (r *snapshotRun) outOfTime(what string) bool {
	if r.ctx.Err() == nil {
		return false
	}
	r.fail(what + " left out: the snapshot ran out of its time")
	return true
}

// each runs fn for 0 to n-1, snapshotWorkers at a time and started in order.
// fn returns an error for what could not be read; what(i) names it. Errors are
// recorded in order, those from running out of time as one.
func (r *snapshotRun) each(n int, what func(i int) string, fn func(i int) error) {
	r.allow(n)
	errs := make([]error, n)
	late := make([]bool, n)
	var next atomic.Int64
	var wg sync.WaitGroup
	for range min(n, snapshotWorkers) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := int(next.Add(1)) - 1; i < n; i = int(next.Add(1)) - 1 {
				if r.ctx.Err() != nil {
					late[i] = true
					continue
				}
				errs[i] = fn(i)
				late[i] = errs[i] != nil && r.ctx.Err() != nil
			}
		}()
	}
	wg.Wait()
	firstLate, lates := "", 0
	for i := range n {
		switch {
		case late[i]:
			if lates == 0 {
				firstLate = what(i)
			}
			lates++
		case errs[i] != nil:
			r.fail(what(i) + ": " + errs[i].Error())
		}
	}
	if lates > 1 {
		firstLate += fmt.Sprintf(" and %d more", lates-1)
	}
	if lates > 0 {
		r.fail(firstLate + " left out: the snapshot ran out of its time")
	}
}

// drillSnapshot builds the snapshot of a local-warehouse workspace, or nil
// when the workspace has not turned it on (hosted.snapshot, ADR-036: off
// unless set). Each part that fails or runs out of time is left
// out with a note and listed in incomplete; the rest is still published.
func (s *Service) drillSnapshot(ctx context.Context, now time.Time) *DrillSnapshot {
	m, _ := workspace.Load(s.workspace)
	if m == nil || m.Hosted == nil || !m.Hosted.Snapshot {
		return nil
	}
	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	snap := &DrillSnapshot{At: now.UTC().Format(time.RFC3339)}
	r := &snapshotRun{ctx: ctx, snap: snap, deadline: time.Now().Add(SnapshotBudget), timer: time.AfterFunc(SnapshotBudget, cancel)}
	defer r.timer.Stop()

	var tables []CatalogTableRef
	if s.catalogSnapshotFn != nil {
		cat, refs, err := s.catalogSnapshotFn(ctx)
		if err == nil {
			cat, err = scrubPaths(cat, s.workspace)
		}
		if err != nil {
			if !r.outOfTime("the catalog") {
				r.fail("catalog not published: " + err.Error())
			}
		} else {
			snap.Catalog, tables = cat, refs
			r.allow(len(tables)) // each may be an event source
		}
	}
	if len(tables) > 0 && s.dashResolver != nil {
		if prov, err := s.dashResolver.ForWarehouse(workspace.WarehouseLocal); err == nil {
			snap.Snapshots = map[string]*observability.SnapshotsResult{}
			for _, t := range tables {
				if r.outOfTime("table snapshots") {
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

	boards := s.snapshotDashboards(r, now)
	// Event sources (ADR-038) last: the dashboards and table snapshots
	// were published before them and keep their time, and at the cap the
	// oldest events go first (marshalWithinCap).
	if len(tables) > 0 && !r.outOfTime("segment events") {
		ex, notes, failed, err := s.buildEventExtracts(ctx)
		for _, n := range notes {
			r.note(n)
		}
		for _, f := range failed {
			r.fail(f)
		}
		if err != nil {
			r.fail("segment events not published: " + err.Error())
		} else {
			snap.Events = ex
		}
	}
	// The sample rows of the output tables come last: a slow sample never
	// pushes a dashboard widget or an event extract out (ADR-046).
	if len(tables) > 0 {
		s.snapshotSamples(r, tables)
	}
	// The select controls' option lists and the results for their other
	// values are the most queries, so they run after everything else.
	s.snapshotPicks(r, s.snapshotOptions(r, boards))
	return snap
}

// DrillSampleRows is how many rows of each output table the snapshot keeps
// (ADR-046 point 4).
const DrillSampleRows = 20

// snapshotSamples adds the first rows of each output table to snap, through
// the provider call the local table page uses (GET /data/table). A table
// whose rows name the workspace root on the Mac is left out with a note, so
// no path leaves the Mac.
func (s *Service) snapshotSamples(r *snapshotRun, tables []CatalogTableRef) {
	if s.dashResolver == nil {
		return
	}
	prov, err := s.dashResolver.ForWarehouse(workspace.WarehouseLocal)
	if err != nil {
		return
	}
	var outputs []CatalogTableRef
	for _, t := range tables {
		if t.Output {
			outputs = append(outputs, t)
		}
	}
	name := func(i int) string { return outputs[i].Database + "." + outputs[i].Table }
	results := make([]*observability.SampleTableResult, len(outputs))
	r.each(len(outputs), func(i int) string { return "sample rows of " + name(i) }, func(i int) error {
		t := outputs[i]
		res, err := prov.SampleTable(r.ctx, observability.SampleTableQuery{Database: t.Database, Table: t.Table, PipelineDir: t.Dir, Limit: DrillSampleRows})
		if err != nil || res == nil {
			// The error itself may name a path on this machine.
			return errors.New("not published, the read failed")
		}
		results[i] = res
		return nil
	})
	abs, _ := filepath.Abs(s.workspace)
	for i, res := range results {
		if res == nil {
			continue
		}
		if b, err := json.Marshal(res); err != nil || (abs != "" && strings.Contains(string(b), abs)) {
			r.note(fmt.Sprintf("sample rows of %s left out: they name a path on this machine", name(i)))
			continue
		}
		if r.snap.Samples == nil {
			r.snap.Samples = map[string]*observability.SampleTableResult{}
		}
		r.snap.Samples[name(i)] = res
	}
}

// snapshotDashboards adds each dashboard dataset's result to snap. The
// datasets of headline widgets (ADR-045) go first, across all dashboards,
// so a snapshot that runs out of time leaves out the others. It
// returns the dashboards with their defaults, for snapshotOptions.
func (s *Service) snapshotDashboards(r *snapshotRun, now time.Time) []pickBoard {
	ctx, snap := r.ctx, r.snap
	list, err := s.ListDashboards(ctx)
	if err != nil {
		r.fail("dashboards not published: " + err.Error())
		return nil
	}
	type job struct {
		slug   string
		d      Dashboard
		ds     DashboardDataset
		params map[string]string
	}
	var first, rest []job
	var boards []pickBoard
	for _, sum := range list {
		d, err := s.GetDashboard(ctx, sum.Slug)
		if err != nil {
			r.fail(fmt.Sprintf("dashboard %s not published: %v", sum.Slug, err))
			continue
		}
		params := map[string]string{}
		resolveControlDefaults(d.Controls, d.Datasets, params, now)
		boards = append(boards, pickBoard{slug: sum.Slug, d: d, params: params})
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
	// The segment source (ADR-037) keeps its session rows, up to
	// SegmentSnapshotRows; a widget result keeps DrillWidgetRows.
	isSegments := func(j job) bool { return j.d.Segments != nil && j.d.Segments.Dataset == j.ds.Name }
	var jobs []job
	var queries []snapshotQuery
	for _, j := range append(first, rest...) {
		what := fmt.Sprintf("dashboard %s dataset %s", j.slug, j.ds.Name)
		expanded, err := expandPlaceholders(j.ds.SQL, j.params)
		if err != nil {
			r.note(what + ": " + err.Error())
			continue
		}
		maxRows := DrillWidgetRows
		if isSegments(j) {
			maxRows = SegmentSnapshotRows
		}
		jobs = append(jobs, j)
		queries = append(queries, snapshotQuery{what: what, dir: j.ds.Dir, sql: expanded, maxRows: maxRows})
	}
	for i, res := range s.snapshotQueries(r, queries) {
		if res == nil {
			continue
		}
		j, ds := jobs[i], jobs[i].ds
		if isSegments(j) {
			if snap.Segments == nil {
				snap.Segments = map[string]*observability.QueryResult{}
			}
			snap.Segments[DashboardWidgetKey(ds.Dir, ds.SQL)] = res
			continue
		}
		if snap.Widgets == nil {
			snap.Widgets = map[string]*observability.QueryResult{}
		}
		key := DashboardWidgetKey(ds.Dir, ds.SQL)
		picks := SelectPicks(ds.SQL, j.params)
		if prev, ok := snap.WidgetPicks[key]; ok && !maps.Equal(prev, picks) {
			// Another dashboard has the same dataset with another default.
			snap.addPick(DashboardPickKey(ds.Dir, ds.SQL, picks), res)
			continue
		}
		snap.Widgets[key] = res
		if len(picks) > 0 {
			if snap.WidgetPicks == nil {
				snap.WidgetPicks = map[string]map[string]string{}
			}
			snap.WidgetPicks[key] = picks
		}
	}
	return boards
}

// snapshotQuery is one query of the snapshot; what names it in a note.
type snapshotQuery struct {
	what, dir, sql string
	maxRows        int
}

// snapshotQueries runs qs and returns their results in order, nil for one
// that failed or ran out of time (recorded in r).
func (s *Service) snapshotQueries(r *snapshotRun, qs []snapshotQuery) []*observability.QueryResult {
	out := make([]*observability.QueryResult, len(qs))
	r.each(len(qs), func(i int) string { return qs[i].what }, func(i int) error {
		res, err := s.Query(r.ctx, qs[i].sql, QueryOptions{Dir: qs[i].dir, MaxRows: qs[i].maxRows})
		if err == nil {
			out[i] = res
		}
		return err
	})
	return out
}

// pickBoard is a dashboard with its controls' defaults.
type pickBoard struct {
	slug   string
	d      Dashboard
	params map[string]string
}

// pickJob is one dataset to run with one select value picked.
type pickJob struct {
	slug   string
	ds     DashboardDataset
	params map[string]string
}

// DrillPickValues is how many values of one select control get their results
// published; the picker still lists every value.
const DrillPickValues = 50

func (d *DrillSnapshot) addPick(key string, res *observability.QueryResult) {
	if d.Picks == nil {
		d.Picks = map[string]*observability.QueryResult{}
	}
	d.Picks[key] = res
}

// snapshotOptions stores the option list of each select control and returns
// the dataset runs its values need.
func (s *Service) snapshotOptions(r *snapshotRun, boards []pickBoard) []pickJob {
	// The option queries as the picker asks for them (no params).
	type ref struct {
		slug, control string
	}
	var refs []ref
	var controls []DashboardControl
	var queries []snapshotQuery
	for _, b := range boards {
		for _, c := range b.d.Controls {
			if c.Type != "select" || strings.TrimSpace(c.SQL) == "" {
				continue
			}
			what := fmt.Sprintf("dashboard %s control %s", b.slug, c.Name)
			sql, err := expandPlaceholders(c.SQL, nil)
			if err != nil {
				r.note(what + ": " + err.Error())
				continue
			}
			refs, controls = append(refs, ref{b.slug, c.Name}), append(controls, c)
			queries = append(queries, snapshotQuery{what: what, dir: c.Dir, sql: sql, maxRows: DrillWidgetRows})
		}
	}
	fromSQL := map[ref][]string{}
	for i, res := range s.snapshotQueries(r, queries) {
		if res == nil {
			continue
		}
		if r.snap.Options == nil {
			r.snap.Options = map[string]*observability.QueryResult{}
		}
		r.snap.Options[DashboardWidgetKey(controls[i].Dir, controls[i].SQL)] = res
		for _, row := range res.Rows {
			if len(row) > 0 {
				fromSQL[refs[i]] = append(fromSQL[refs[i]], row[0])
			}
		}
	}

	var jobs []pickJob
	for _, b := range boards {
		values := map[string][]string{}
		base := maps.Clone(b.params)
		for _, c := range b.d.Controls {
			if c.Type != "select" {
				continue
			}
			what := fmt.Sprintf("dashboard %s control %s", b.slug, c.Name)
			list := c.Options
			if l := fromSQL[ref{b.slug, c.Name}]; len(l) > 0 {
				list = l
			}
			seen := map[string]bool{"": true}
			for _, v := range list {
				if seen[v] {
					continue
				}
				if len(seen) > DrillPickValues {
					r.note(fmt.Sprintf("%s: only the first %d values have their results published", what, DrillPickValues))
					break
				}
				seen[v] = true
				values[c.Name] = append(values[c.Name], v)
			}
			// A control with no default stands at its first value while
			// another one is varied.
			if _, ok := base[c.Name]; !ok && len(values[c.Name]) > 0 {
				base[c.Name] = values[c.Name][0]
			}
		}
		for _, c := range b.d.Controls {
			for _, v := range values[c.Name] {
				params := maps.Clone(base)
				params[c.Name] = v
				for _, ds := range b.d.Datasets {
					isSegments := b.d.Segments != nil && b.d.Segments.Dataset == ds.Name
					if !isSegments && readsControl(ds.SQL, c.Name, params) {
						jobs = append(jobs, pickJob{slug: b.slug, ds: ds, params: params})
					}
				}
			}
		}
	}
	return jobs
}

// readsControl says if sql reads the control and params sets every
// placeholder of it. One that is not set was noted with the default's run.
func readsControl(sql, control string, params map[string]string) bool {
	reads := false
	for _, m := range dashboardsql.PlaceholderRE.FindAllStringSubmatch(sql, -1) {
		if _, ok := params[m[1]]; !ok {
			return false
		}
		reads = reads || m[1] == control
	}
	return reads
}

// snapshotPicks runs jobs, skipping the results snap already holds. A value
// that fails or runs out of time is left out with a note.
func (s *Service) snapshotPicks(r *snapshotRun, jobs []pickJob) {
	snap := r.snap
	seen := map[string]bool{}
	var run []pickJob
	var queries []snapshotQuery
	for _, j := range jobs {
		picks := SelectPicks(j.ds.SQL, j.params)
		pickKey := DashboardPickKey(j.ds.Dir, j.ds.SQL, picks)
		if seen[pickKey] || snap.StoredResult(j.ds.Dir, j.ds.SQL, j.params) != nil {
			continue
		}
		seen[pickKey] = true
		what := fmt.Sprintf("dashboard %s dataset %s for %v", j.slug, j.ds.Name, picks)
		sql, err := expandPlaceholders(j.ds.SQL, j.params)
		if err != nil {
			r.note(what + ": " + err.Error())
			continue
		}
		run = append(run, j)
		queries = append(queries, snapshotQuery{what: what, dir: j.ds.Dir, sql: sql, maxRows: DrillWidgetRows})
	}
	for i, res := range s.snapshotQueries(r, queries) {
		if res == nil {
			continue
		}
		j := run[i]
		key := DashboardWidgetKey(j.ds.Dir, j.ds.SQL)
		if _, known := snap.WidgetPicks[key]; !known {
			// The default gave no result (none declared, or it failed): mark
			// the dataset as one whose picks are stored.
			if snap.WidgetPicks == nil {
				snap.WidgetPicks = map[string]map[string]string{}
			}
			snap.WidgetPicks[key] = map[string]string{}
		}
		snap.addPick(DashboardPickKey(j.ds.Dir, j.ds.SQL, SelectPicks(j.ds.SQL, j.params)), res)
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
