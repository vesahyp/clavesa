package service

import (
	"context"
	"encoding/json"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/vesahyp/clavesa/internal/segments"
)

const cloudCatalog = `{"tables":[
 {"database":"clavesa_web__gold","name":"fact_events","columns":[{"name":"canonical_user_id","type":"string"},{"name":"edge_time","type":"timestamp"},{"name":"props","type":"map<string,string>"}]},
 {"database":"clavesa_web__gold","name":"dim_session","columns":[{"name":"session_id","type":"string"}]},
 {"database":"clavesa_web_system__pipelines","name":"fact_events","columns":[]}
]}`

// cloudService is a cloud workspace whose Athena is run: every SQL text
// it gets is recorded.
func cloudService(t *testing.T, manifest string, rows [][]string) (*Service, *[]string) {
	t.Helper()
	s := New(t.TempDir())
	if err := os.WriteFile(s.workspace+"/clavesa.json", []byte(manifest), 0o644); err != nil {
		t.Fatal(err)
	}
	s.WithCatalogSnapshot(func(context.Context) (json.RawMessage, []CatalogTableRef, error) {
		return json.RawMessage(cloudCatalog), []CatalogTableRef{
			{Database: "clavesa_web__gold", Table: "fact_events", Dir: "gold"},
			{Database: "clavesa_web__gold", Table: "dim_session", Dir: "gold"},
			{Database: "clavesa_web_system__pipelines", Table: "fact_events"},
		}, nil
	})
	var sqls []string
	run := func(_ context.Context, sql string, max int) ([][]string, bool, error) {
		sqls = append(sqls, sql)
		if max != CloudEventRows {
			t.Errorf("max %d", max)
		}
		return rows, false, nil
	}
	s.WithEventExtracts(func(ctx context.Context) ([]EventExtract, error) { return s.BuildCloudEventExtracts(ctx, run) })
	return s, &sqls
}

func cloudRows() [][]string {
	now := time.Now().Unix()
	t := func(ago int64) string { return strconv.FormatInt(now-ago, 10) }
	return [][]string{
		{"heineli.fi", "u1", "s1", t(100), "pageview", "/a?em=x@y.fi", "https://www.google.com/search?q=me", "FI", "mobile", `{"k":"v","em":"x@y.fi"}`},
		{"heineli.fi", "u1", "s1", t(90), "pageview", "/b#top", "", "FI", "mobile", ""},
		{"heineli.fi", "u2", "s2", t(80), "pageview", "/a", "", "SE", "desktop", ""},
		{"Webbaa.com", "u3", "s3", t(70), "pageview", "/", "", "FI", "desktop", ""},
		{"heineli.fi", "", "s4", t(60), "pageview", "/", "", "FI", "desktop", ""}, // no visitor: dropped
	}
}

func TestBuildCloudEventExtracts(t *testing.T) {
	s, sqls := cloudService(t, `{"name":"web","cloud":"aws","version":1}`, cloudRows())
	list, err := s.EventSources(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	// One query: the system database and dim_session are not read. The
	// props column is selected with no segments setting (ADR-039).
	if len(*sqls) != 1 || (*sqls)[0] != readyAthenaSQL("clavesa_web__gold", "fact_events", true, time.Now()) {
		t.Fatalf("SQL run: %q", *sqls)
	}
	if len(list) != 2 || list[0].Slug != "fact-events-heineli-fi" || list[1].Slug != "fact-events-webbaa-com" || !list[0].Sessions {
		t.Fatalf("sources: %+v", list)
	}
	xs, err := s.evExtracts(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	h := xs[0]
	if len(h.Rows) != 3 {
		t.Fatalf("heineli rows: %d", len(h.Rows))
	}
	r := h.Rows[0]
	if r[1] == "u1" || r[2] == "s1" || len(r[1]) != 20 {
		t.Errorf("ids not keyed: %q %q", r[1], r[2])
	}
	if r[5] != "/a" || r[6] != "www.google.com" || r[9] != `{"em":"x@y.fi","k":"v"}` {
		t.Errorf("extract rules: page %q referrer %q props %q", r[5], r[6], r[9])
	}
	res, err := s.QueryEventSegments(context.Background(), "fact-events-heineli-fi", segments.EventRequest{
		Days: 30, Segments: []segments.EventSegment{{Conditions: []segments.EventCondition{{Kind: "attr", Field: "device", Values: []string{"mobile"}}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Total.Visitors != 2 || res.Total.Sessions != 2 || res.Segments[0].Visitors != 1 || res.Segments[0].Sessions != 1 {
		t.Errorf("counts: total %+v segment %+v", res.Total, res.Segments[0])
	}
}

func TestBuildCloudEventExtractsProps(t *testing.T) {
	s, sqls := cloudService(t, `{"name":"web","cloud":"aws","version":1,"segments":{}}`, cloudRows())
	xs, err := s.evExtracts(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if (*sqls)[0] != readyAthenaSQL("clavesa_web__gold", "fact_events", true, time.Now()) {
		t.Errorf("props not selected: %q", (*sqls)[0])
	}
	if got := xs[0].Rows[0][9]; got != `{"em":"x@y.fi","k":"v"}` {
		t.Errorf("props: %q (every key)", got)
	}
}

func TestReadyAthenaSQL(t *testing.T) {
	for _, bad := range [][2]string{{"db; DROP", "fact_events"}, {`db"x`, "fact_events"}, {"db", "events_typed"}, {"db", "orders"}} {
		if readyAthenaSQL(bad[0], bad[1], false, time.Now()) != "" {
			t.Errorf("%v: SQL made", bad)
		}
	}
	day := time.Date(2026, 12, 10, 15, 4, 5, 0, time.UTC)
	sql := readyAthenaSQL("clavesa_x__gold", "fact_events", false, day)
	if readyAthenaSQL("clavesa_x__gold", "fact_events", false, day.Add(8*time.Hour)) != sql {
		t.Error("the SQL text changes within a UTC day: Athena cannot reuse its result")
	}
	for _, want := range []string{`FROM "clavesa_x__gold"."fact_events"`, "event_date >= DATE '2026-09-10'", "edge_time >= TIMESTAMP '2026-09-11 00:00:00 UTC'", "LIMIT 50001", "CAST(NULL AS VARCHAR) AS q"} {
		if !strings.Contains(sql, want) {
			t.Errorf("SQL lacks %q:\n%s", want, sql)
		}
	}
	for _, banned := range []string{"user_agent", "c_ip", "user_id,", "composite_user_id", "?", "current_"} {
		if strings.Contains(sql, banned) {
			t.Errorf("SQL has %q", banned)
		}
	}
}

// FuzzCloudSegmentSQL feeds hostile values to every leaf kind and checks
// that the only SQL that reaches Athena is the fixed text of the table:
// no value of a request changes it (ADR-038 point 4, the fuzz test).
func FuzzCloudSegmentSQL(f *testing.F) {
	for _, seed := range []string{
		"'; DROP TABLE x; --", `\' OR 1=1 --`, `%_\`, "(a|aa)*$", "^(a+)+$", `" UNION SELECT 1`,
		"line\nbreak", "ä€😀", "", strings.Repeat("x", 300), "*", "/auto/*", "${jndi:x}",
	} {
		f.Add(seed, 3)
	}
	old := SegmentCacheTTL
	SegmentCacheTTL = 0 // every query loads, so every query shows its SQL
	f.Cleanup(func() { SegmentCacheTTL = old })
	f.Fuzz(func(t *testing.T, v string, n int) {
		s, sqls := cloudService(t, `{"name":"web","cloud":"aws","version":1,"segments":{}}`, cloudRows())
		want := readyAthenaSQL("clavesa_web__gold", "fact_events", true, time.Now())
		props := []segments.PropFilter{{Key: v, Op: "is", Values: []string{v}}, {Key: "k", Op: "contains", Values: []string{v}},
			{Key: "k", Op: "matches", Values: []string{v}}, {Key: v, Op: "not_set"}}
		leaves := []segments.EventCondition{
			{Kind: "attr", Field: "country", Values: []string{v}},
			{Kind: "attr", Field: v, Values: []string{v}},
			{Kind: "came_from", Values: []string{v}},
			{Kind: "pages", N: n, Pattern: v},
			{Kind: "event", Name: v, N: n, Props: props},
			{Kind: "event", Name: "pageview", Split: v},
			{Kind: "visits", N: n},
			{Kind: "signed_in", N: n},
			{Kind: "attr", Field: "plan", Values: []string{v}},
			{Kind: "sequence", Window: v, Steps: []segments.SeqStep{{Kind: "pages", Pattern: v}, {Kind: "event", Name: v, Props: props[:1]}}},
		}
		for _, c := range leaves {
			for _, not := range []bool{false, true} {
				c.Not = not
				req := segments.EventRequest{Days: n, Start: v, Scope: v, Next: true, Values: &segments.ValuesFor{Name: v},
					Segments: []segments.EventSegment{{Name: v, Match: v, Within: v, Conditions: []segments.EventCondition{c}}}}
				_, _ = s.QueryEventSegments(context.Background(), v, req)
				_, _ = s.QueryEventSegments(context.Background(), "fact-events-heineli-fi", req)
				req.Start, req.Scope, req.Segments[0].Match, req.Segments[0].Within = "", "", "", ""
				_, _ = s.QueryEventSegments(context.Background(), "fact-events-heineli-fi", req)
				req.Scope = "people" // ADR-041
				_, _ = s.QueryEventSegments(context.Background(), "fact-events-heineli-fi", req)
			}
		}
		// A plain request, so a run whose hostile requests were all
		// refused still checks one SQL text.
		if _, err := s.QueryEventSegments(context.Background(), "fact-events-heineli-fi", segments.EventRequest{Days: 30, Segments: []segments.EventSegment{{}}}); err != nil {
			t.Fatal(err)
		}
		for _, got := range *sqls {
			if got != want {
				t.Fatalf("a request changed the SQL:\n%s", got)
			}
		}
	})
}

// FuzzReadyAthenaSQLName: the only text of the SQL that does not come
// from the code is the database name of the workspace's own catalog. A
// name that is not [A-Za-z0-9_]+ gives no SQL; one that is appears once,
// quoted, and nothing else changes.
func FuzzReadyAthenaSQLName(f *testing.F) {
	for _, seed := range []string{"clavesa_web_traffic__gold", `a"; DROP`, "a.b", "", "x\nSELECT", "ä"} {
		f.Add(seed)
	}
	day := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	ref := readyAthenaSQL("DB", "fact_events", true, day)
	f.Fuzz(func(t *testing.T, db string) {
		sql := readyAthenaSQL(db, "fact_events", true, day)
		if !safeName.MatchString(db) {
			if sql != "" {
				t.Fatalf("%q: SQL made", db)
			}
			return
		}
		if strings.Replace(sql, `"`+db+`".`, `"DB".`, 1) != ref {
			t.Fatalf("%q changed more than the quoted name:\n%s", db, sql)
		}
	})
}
