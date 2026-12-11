package service

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
)

const mappingCatalog = `{"tables":[
 {"database":"ws__traffic","name":"fact_events","columns":[{"name":"session_id","type":"string"},{"name":"edge_time","type":"timestamp"}]},
 {"database":"ws__traffic","name":"enriched","columns":[{"name":"visitor_id","type":"string"},{"name":"session_id","type":"string"},{"name":"edge_time","type":"timestamp"},{"name":"page_path","type":"string"},{"name":"referrer_host","type":"string"},{"name":"e","type":"string"},{"name":"q","type":"map<string,string>"}]},
 {"database":"ws__traffic","name":"daily","columns":[{"name":"day","type":"date"},{"name":"site","type":"string"},{"name":"visitors","type":"bigint"}]},
 {"database":"ws_system__pipelines","name":"runs","columns":[{"name":"run_id","type":"string"},{"name":"started_at","type":"timestamp"}]}
]}`

func mappingService(t *testing.T) *Service {
	t.Helper()
	s, _ := segService(t)
	s.WithSegmentCatalog(func(context.Context) (json.RawMessage, error) { return json.RawMessage(mappingCatalog), nil })
	s.WithEventExtracts(func(context.Context) ([]EventExtract, error) {
		return []EventExtract{{Key: "fact-events-example-com", Title: "example.com", Table: "ws__traffic.fact_events", Domain: "example.com"}}, nil
	})
	return s
}

func TestSegmentTables(t *testing.T) {
	s := mappingService(t)
	res, err := s.SegmentTables(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]SegmentTable{}
	var order []string
	for _, x := range res.Tables {
		got[x.Table] = x
		order = append(order, x.Table)
	}
	if strings.Join(order, ",") != "fact_events,daily,enriched" {
		t.Fatalf("order %v (the system table must not be listed)", order)
	}
	if got["fact_events"].Status != TableReady || len(got["fact_events"].Sources) != 1 {
		t.Errorf("fact_events: %+v", got["fact_events"])
	}
	if e := got["enriched"]; e.Status != TableMap || e.Suggest.Visitor != "visitor_id" || e.Suggest.Time != "edge_time" ||
		e.Suggest.Page != "page_path" || e.Suggest.Referrer != "referrer_host" || e.Suggest.Event != "e" {
		t.Errorf("enriched: %+v", e)
	}
	// An aggregate table can be mapped too; the note says what the guess
	// did not find (Vesa, 2026-12-08).
	if d := got["daily"]; d.Status != TableMap || d.Suggest.Time != "day" {
		t.Errorf("daily: %+v", d)
	}
	for g, want := range map[SegmentRoles]string{
		{Visitor: "v", Time: "t"}: "",
		{Session: "s", Time: "t"}: "",
		{Time: "t"}:               "no visitor column found, choose one",
		{Visitor: "v"}:            "no time column found, choose one",
		{}:                        "no visitor or time column found, choose them",
	} {
		if got := guessNote(g); got != want {
			t.Errorf("guessNote(%+v) = %q, want %q", g, got, want)
		}
	}
	if e := got["enriched"]; e.Note != "" {
		t.Errorf("enriched has a note: %q", e.Note)
	}
	if !res.CanMap {
		t.Error("the Mac may map")
	}
}

func TestSaveSegmentMapping(t *testing.T) {
	s := mappingService(t)
	ctx := context.Background()
	m := SegmentMapping{Table: "ws__traffic.enriched", Roles: SegmentRoles{Visitor: "visitor_id", Time: "edge_time", Page: "page_path"}}

	if _, err := s.SaveSegmentMapping(WithCanMap(ctx, false), m, false); !IsMappingForbidden(err) {
		t.Fatalf("a viewer saved a mapping: %v", err)
	}
	res, err := s.SaveSegmentMapping(WithCanMap(ctx, true), m, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, x := range res.Tables {
		if x.Table == "enriched" && (x.Status != TableMapped || x.Mapping == nil || x.Mapping.Roles.Page != "page_path") {
			t.Fatalf("enriched after save: %+v", x)
		}
	}
	if r, _ := s.SegmentTables(WithCanMap(ctx, false)); r.CanMap {
		t.Error("a viewer is told it can map")
	}
	for name, bad := range map[string]SegmentMapping{
		"no time":        {Table: "ws__traffic.enriched", Roles: SegmentRoles{Visitor: "visitor_id"}},
		"no id":          {Table: "ws__traffic.enriched", Roles: SegmentRoles{Time: "edge_time"}},
		"missing column": {Table: "ws__traffic.enriched", Roles: SegmentRoles{Visitor: "nope", Time: "edge_time"}},
		"injection":      {Table: "ws__traffic.enriched", Roles: SegmentRoles{Visitor: "visitor_id) --", Time: "edge_time"}},
		"ready table":    {Table: "ws__traffic.fact_events", Roles: SegmentRoles{Session: "session_id", Time: "edge_time"}},
	} {
		if _, err := s.SaveSegmentMapping(ctx, bad, false); !IsSegmentRequestError(err) {
			t.Errorf("%s: %v, want a request error", name, err)
		}
	}
	for name, bad := range map[string]SegmentMapping{
		"system table": {Table: "ws_system__pipelines.runs", Roles: SegmentRoles{Visitor: "run_id", Time: "started_at"}},
		"other table":  {Table: "other__db.events", Roles: SegmentRoles{Visitor: "v", Time: "t"}},
	} {
		if _, err := s.SaveSegmentMapping(ctx, bad, false); err == nil {
			t.Errorf("%s: saved", name)
		}
	}
	// Any column takes any role: an aggregate table, a number as the
	// visitor, a string as the time.
	for name, ok := range map[string]SegmentMapping{
		"aggregate": {Table: "ws__traffic.daily", Roles: SegmentRoles{Visitor: "visitors", Time: "day", Page: "site"}},
		"any type":  {Table: "ws__traffic.enriched", Roles: SegmentRoles{Visitor: "visitor_id", Time: "page_path", Page: "q"}},
	} {
		if _, err := s.SaveSegmentMapping(ctx, ok, false); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	// The saved-segment routes do not reach the mappings document.
	if _, err := s.ListSavedSegments(ctx, MappingsKey); err == nil {
		t.Error("v1 list reached the mappings")
	}
	res, err = s.SaveSegmentMapping(ctx, SegmentMapping{Table: "ws__traffic.enriched"}, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, x := range res.Tables {
		if x.Table == "enriched" && x.Status != TableMap {
			t.Fatalf("after delete: %+v", x)
		}
	}
}

func TestBuildMappingsNewerWins(t *testing.T) {
	s := mappingService(t)
	ctx := context.Background()
	if _, err := s.SaveSegmentMapping(ctx, SegmentMapping{Table: "ws__traffic.enriched", Roles: SegmentRoles{Visitor: "visitor_id", Time: "edge_time"}}, false); err != nil {
		t.Fatal(err)
	}
	s.WithHostedMappings(func(context.Context) ([]byte, error) {
		return []byte(`{"mappings":[{"table":"ws__traffic.enriched","roles":{"session":"session_id","time":"edge_time","event":"e"},"saved_at":"2999-01-01T00:00:00Z"}]}`), nil
	})
	got, notes := s.buildMappings(ctx)
	if len(notes) != 0 || len(got) != 1 || got[0].Roles.Event != "e" || got[0].Roles.Visitor != "" {
		t.Fatalf("merged %+v %v", got, notes)
	}
}

func TestMappedExtractSQL(t *testing.T) {
	sql := mappedExtractSQL("ws__traffic", "enriched", SegmentRoles{Visitor: "visitor_id", Time: "edge_time", Page: "page_path"}, "")
	for _, want := range []string{"FROM ws__traffic.enriched", "CAST(visitor_id AS STRING) AS v", "'pageview' AS e",
		"concat(CAST(visitor_id AS STRING), '-', date_format(CAST(edge_time AS TIMESTAMP), 'yyyyMMdd')) AS s",
		"CAST(page_path AS STRING) AS p", "CAST(NULL AS STRING) AS h", "visitor_id IS NOT NULL"} {
		if !strings.Contains(sql, want) {
			t.Errorf("missing %q in\n%s", want, sql)
		}
	}
	if ev := mappedExtractSQL("ws__traffic", "enriched", SegmentRoles{Visitor: "v", Time: "t", Event: "e"}, ""); !strings.Contains(ev, "coalesce(CAST(e AS STRING), '') NOT IN ('view'") {
		t.Errorf("no noise filter with an event column:\n%s", ev)
	}
	if mappedExtractSQL("ws__traffic", "enriched", SegmentRoles{Visitor: "a;b", Time: "t"}, "") != "" {
		t.Error("an unsafe column name made SQL")
	}
	if refHost("https://www.google.com/search?q=x") != "google.com" && refHost("https://www.google.com/search?q=x") != "www.google.com" {
		t.Errorf("refHost = %q", refHost("https://www.google.com/search?q=x"))
	}
	if refPath("https://ecarbrowser.fi/auto/1?x=1") != "/auto/1" {
		t.Errorf("refPath = %q", refPath("https://ecarbrowser.fi/auto/1?x=1"))
	}
}

// Review of 81ac4c00, finding 3: out of time, the mapped tables are
// left out with a note and no query runs.
func TestMappedTablesOutOfTime(t *testing.T) {
	s := mappingService(t)
	if err := os.WriteFile(s.workspace+"/clavesa.json", []byte(`{"name":"t","cloud":"aws","version":1,"segments":{}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	s.WithCatalogSnapshot(func(context.Context) (json.RawMessage, []CatalogTableRef, error) {
		return json.RawMessage(mappingCatalog), nil, nil
	})
	ctx := context.Background()
	if _, err := s.SaveSegmentMapping(ctx, SegmentMapping{Table: "ws__traffic.enriched", Roles: SegmentRoles{Visitor: "visitor_id", Time: "edge_time"}}, false); err != nil {
		t.Fatal(err)
	}
	done, cancel := context.WithCancel(ctx)
	cancel()
	out, notes, err := s.BuildEventExtracts(done)
	if err != nil || len(out) != 0 {
		t.Fatalf("extracts %+v %v", out, err)
	}
	if strings.Join(notes, "\n") == "" || !strings.Contains(strings.Join(notes, "\n"), "left out, out of time: ws__traffic.enriched") {
		t.Fatalf("notes = %v", notes)
	}
}

// A mapped table in a workspace with no "segments" block is not built,
// and the snapshot notes say why (omatienoo-traffic, 2026-12-08).
func TestMappedTableNoSegmentsBlock(t *testing.T) {
	s := mappingService(t)
	if err := os.WriteFile(s.workspace+"/clavesa.json", []byte(`{"name":"t","cloud":"aws","version":1}`), 0o644); err != nil {
		t.Fatal(err)
	}
	s.WithCatalogSnapshot(func(context.Context) (json.RawMessage, []CatalogTableRef, error) {
		return json.RawMessage(mappingCatalog), nil, nil
	})
	ctx := context.Background()
	if _, notes, _ := s.BuildEventExtracts(ctx); len(notes) != 0 {
		t.Fatalf("notes with no mapping: %v", notes)
	}
	if _, err := s.SaveSegmentMapping(ctx, SegmentMapping{Table: "ws__traffic.enriched", Roles: SegmentRoles{Visitor: "visitor_id", Time: "edge_time"}}, false); err != nil {
		t.Fatal(err)
	}
	out, notes, err := s.BuildEventExtracts(ctx)
	if err != nil || len(out) != 0 || len(notes) != 1 || !strings.Contains(notes[0], `no "segments" block`) {
		t.Fatalf("out %+v notes %v err %v", out, notes, err)
	}
}

// A timestamp is the time before a date, whatever the names: the
// omatienoo events table has day (date) and event_ts (timestamp).
func TestSuggestRolesTimestampBeforeDate(t *testing.T) {
	cols := []SegmentColumn{{Name: "e", Type: "string"}, {Name: "uid", Type: "string"}, {Name: "sid", Type: "string"},
		{Name: "path", Type: "string"}, {Name: "event_ts", Type: "timestamp"}, {Name: "day", Type: "date"}, {Name: "hour", Type: "int"}}
	if got := suggestRoles(cols); got.Time != "event_ts" || got.Visitor != "uid" || got.Session != "sid" || got.Page != "path" || got.Event != "e" {
		t.Errorf("%+v", got)
	}
	if got := suggestRoles([]SegmentColumn{{Name: "uid", Type: "string"}, {Name: "day", Type: "date"}}); got.Time != "day" {
		t.Errorf("only a date: %+v", got)
	}
}

func TestMappedPropertiesKeepOnlyAllowedKeys(t *testing.T) {
	r := SegmentRoles{Visitor: "uid", Time: "event_ts", Event: "e", Properties: "q"}
	if sql := mappedExtractSQL("ws__traffic", "events", r, "map<string,string>"); !strings.Contains(sql, "to_json(q) AS q") {
		t.Errorf("a map column is not written as JSON:\n%s", sql)
	}
	if sql := mappedExtractSQL("ws__traffic", "events", r, "string"); !strings.Contains(sql, "CAST(q AS STRING) AS q") {
		t.Errorf("a string column is not cast:\n%s", sql)
	}
	allow := map[string]bool{"name": true, "method": true}
	key := []byte("k")
	for raw, want := range map[string]string{
		`{"name":"signin","uid":"u1","sid":"s1"}`: `{"name":"signin"}`,
		`?method=google&uid=u1`:                   `{"method":"google"}`,
		`uid=u1&sid=s1`:                           ``,
		``:                                        ``,
	} {
		row := mappedRow(key, []string{"", "u1", "s1", "1", "screen", "/", "", "", "", raw}, allow)
		if row[9] != want {
			t.Errorf("props of %q = %q, want %q", raw, row[9], want)
		}
	}
	if row := mappedRow(key, []string{"", "u1", "s1", "1", "screen", "/", "", "", "", `{"name":"x"}`}, nil); row[9] != "" {
		t.Errorf("no allow list kept %q", row[9])
	}
}

func TestPropertiesRoleNeedsMapOrString(t *testing.T) {
	ent := catalogEntry{Database: "ws__traffic", Name: "events", Columns: []SegmentColumn{{Name: "uid", Type: "string"}, {Name: "ts", Type: "timestamp"}, {Name: "q", Type: "map<string,string>"}, {Name: "n", Type: "bigint"}}}
	if err := validateMapping(SegmentMapping{Table: "ws__traffic.events", Roles: SegmentRoles{Visitor: "uid", Time: "ts", Properties: "q"}}, ent); err != nil {
		t.Errorf("map column refused: %v", err)
	}
	if err := validateMapping(SegmentMapping{Table: "ws__traffic.events", Roles: SegmentRoles{Visitor: "uid", Time: "ts", Properties: "n"}}, ent); err == nil {
		t.Error("a bigint column took the properties role")
	}
	if got := suggestRoles(ent.Columns); got.Properties != "q" {
		t.Errorf("suggested properties = %q", got.Properties)
	}
}
