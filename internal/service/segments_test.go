package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/vesahyp/clavesa/internal/observability"
	"github.com/vesahyp/clavesa/internal/segments"
)

func segService(t *testing.T) (*Service, *int) {
	t.Helper()
	s := dashService(t, &fakeProvider{})
	ctx := context.Background()
	_, err := s.SaveDashboard(ctx, Dashboard{
		Slug: "site", Title: "Site",
		Datasets: []DashboardDataset{{Name: "sessions", Dir: "traffic", SQL: "SELECT * FROM sessions"}},
		Widgets:  []DashboardWidget{},
		Segments: &DashboardSegments{Dataset: "sessions"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.SaveDashboard(ctx, Dashboard{Slug: "plain", Title: "Plain", Datasets: []DashboardDataset{}, Widgets: []DashboardWidget{}}); err != nil {
		t.Fatal(err)
	}
	calls := 0
	s.WithSegmentRows(func(_ context.Context, ds DashboardDataset) (*observability.QueryResult, error) {
		calls++
		if ds.Name != "sessions" || ds.Dir != "traffic" {
			t.Errorf("ran %+v", ds)
		}
		return &observability.QueryResult{
			Columns: []observability.SampleTableColumn{{Name: "session_id"}, {Name: "visitor_id"}, {Name: "day"}, {Name: "device"}},
			Rows: [][]string{
				{"a", "v1", "2026-12-01", "mobile"},
				{"b", "v2", "2026-12-01", "desktop"},
				{"c", "v1", "2026-12-02", "mobile"},
			},
		}, nil
	})
	return s, &calls
}

func TestSegmentSourcesAndQuery(t *testing.T) {
	s, calls := segService(t)
	ctx := context.Background()
	src, err := s.SegmentSources(ctx)
	if err != nil || len(src) != 1 || src[0].Slug != "site" {
		t.Fatalf("sources = %+v %v", src, err)
	}
	mobile := segments.Definition{Match: "all", Conditions: []segments.Condition{{Field: "device", Op: "is", Values: []string{"mobile"}}}}
	res, err := s.QuerySegments(ctx, "site", segments.Request{Start: "2026-12-01", End: "2026-12-02", Segments: []segments.Definition{mobile}})
	if err != nil {
		t.Fatal(err)
	}
	if res.Total.Sessions != 3 || res.Segments[0].Sessions != 2 || res.Segments[0].Visitors != 1 {
		t.Fatalf("result = %+v %+v", res.Total, res.Segments)
	}
	if _, err := s.QuerySegments(ctx, "site", segments.Request{}); err != nil || *calls != 1 {
		t.Fatalf("second query ran the source again: calls=%d err=%v", *calls, err)
	}
	if _, err := s.QuerySegments(ctx, "plain", segments.Request{}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("no source: %v, want not exist", err)
	}
	bad := segments.Definition{Match: "all", Conditions: []segments.Condition{{Field: "ip", Op: "is", Values: []string{"x"}}}}
	if _, err := s.QuerySegments(ctx, "site", segments.Request{Segments: []segments.Definition{bad}}); !IsSegmentRequestError(err) {
		t.Fatalf("bad field: %v, want a request error", err)
	}
	if _, err := s.QuerySegments(ctx, "../x", segments.Request{}); !IsSegmentRequestError(err) {
		t.Fatalf("bad slug: %v, want a request error", err)
	}
}

func TestSavedSegments(t *testing.T) {
	s, _ := segService(t)
	ctx := context.Background()
	d := segments.Definition{Match: "any", Conditions: []segments.Condition{{Field: "device", Op: "is", Values: []string{"mobile"}}}}
	if _, err := s.SaveSegment(ctx, "site", SavedSegment{Name: "Mobile", Definition: d}); err != nil {
		t.Fatal(err)
	}
	list, err := s.SaveSegment(ctx, "site", SavedSegment{Name: "mobile", Definition: d})
	if err != nil || len(list) != 1 {
		t.Fatalf("replace by name: %+v %v", list, err)
	}
	if _, err := os.Stat(s.workspace + "/" + SegmentsDir + "/site.json"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SaveSegment(ctx, "plain", SavedSegment{Name: "x", Definition: d}); err == nil {
		t.Fatal("saved to a dashboard with no segment source")
	}
	if _, err := s.SaveSegment(ctx, "site", SavedSegment{Name: " ", Definition: d}); !IsSegmentRequestError(err) {
		t.Fatalf("empty name: %v", err)
	}
	list, err = s.DeleteSegment(ctx, "site", "MOBILE")
	if err != nil || len(list) != 0 {
		t.Fatalf("delete: %+v %v", list, err)
	}
	if _, err := s.DeleteSegment(ctx, "site", "gone"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("delete missing: %v", err)
	}
}

func TestSegmentsUnknownDataset(t *testing.T) {
	s := dashService(t, &fakeProvider{})
	_, err := s.SaveDashboard(context.Background(), Dashboard{Slug: "x", Title: "x", Datasets: []DashboardDataset{}, Widgets: []DashboardWidget{}, Segments: &DashboardSegments{Dataset: "nope"}})
	if err == nil {
		t.Fatal("a segments block naming no dataset must not save")
	}
}

// conflictStore answers a conflict on the first Put, as S3 does when
// another save wrote in between.
type conflictStore struct {
	data    []byte
	version int
	puts    int
}

func (c *conflictStore) Get(_ context.Context, _ string) ([]byte, string, error) {
	if c.data == nil {
		return nil, "", os.ErrNotExist
	}
	return c.data, string(rune('0' + c.version)), nil
}

func (c *conflictStore) Put(_ context.Context, _ string, data []byte, version string) error {
	c.puts++
	if c.puts == 1 {
		// another save lands first
		c.data = []byte(`{"segments":[{"name":"Other","definition":{"match":"all","conditions":[]}}]}`)
		c.version++
		return ErrSegmentConflict
	}
	want := ""
	if c.data != nil {
		want = string(rune('0' + c.version))
	}
	if version != want {
		return ErrSegmentConflict
	}
	c.data = data
	c.version++
	return nil
}

func TestSavedSegmentsConflictLimitsAndSaved(t *testing.T) {
	s, _ := segService(t)
	ctx := context.Background()
	st := &conflictStore{}
	s.WithSegmentStore(st)
	d := segments.Definition{Match: "all", Conditions: []segments.Condition{{Field: "device", Op: "is", Values: []string{"mobile"}}}}
	list, err := s.SaveSegment(ctx, "site", SavedSegment{Name: "Mobile", Definition: d})
	if err != nil || len(list) != 2 {
		t.Fatalf("a save after a conflict must keep the other save: %+v %v", list, err)
	}
	// Saved: the stored segments follow the request's own, by name.
	res, err := s.QuerySegments(ctx, "site", segments.Request{Start: "2026-12-01", End: "2026-12-02", Saved: true})
	if err != nil || len(res.Segments) != 2 || res.Segments[1].Name != "Mobile" || res.Segments[1].Sessions != 2 {
		t.Fatalf("saved query: %+v %v", res, err)
	}
	three := []segments.Definition{d, d, d}
	if _, err := s.QuerySegments(ctx, "site", segments.Request{Segments: three}); !IsSegmentRequestError(err) {
		t.Fatalf("3 explicit segments: %v, want a request error", err)
	}
	// The stored document stays under MaxSavedBytes.
	big := segments.Definition{Match: "all"}
	for i := 0; i < 30; i++ {
		vals := make([]string, 10)
		for j := range vals {
			vals[j] = string(make([]byte, 150))
		}
		big.Conditions = append(big.Conditions, segments.Condition{Field: "page", Op: "contains", Values: vals})
	}
	if _, err := s.SaveSegment(ctx, "site", SavedSegment{Name: "Big", Definition: big}); !IsSegmentRequestError(err) {
		t.Fatalf("an oversize save: %v, want a request error", err)
	}
}

func TestSavedSegmentsReadOnly(t *testing.T) {
	s, _ := segService(t)
	s.WithSegmentsReadOnly()
	d := segments.Definition{Match: "all"}
	if _, err := s.SaveSegment(context.Background(), "site", SavedSegment{Name: "x", Definition: d}); !IsSegmentsReadOnly(err) {
		t.Fatalf("read-only save: %v", err)
	}
	if _, err := os.Stat(s.workspace + "/" + SegmentsDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("read-only wrote the workspace")
	}
}

func TestSavedEventSegments(t *testing.T) {
	s, _ := segService(t)
	ctx := context.Background()
	s.WithEventExtracts(func(context.Context) ([]EventExtract, error) {
		return []EventExtract{{Key: "fact-events-example-com", Title: "example.com", Domain: "example.com",
			Rows: [][]string{{"example.com", "v1", "s1", "1764547200", "pageview", "/a", "", "FI", "mobile", ""}}}}, nil
	})
	seg := segments.EventSegment{Match: "all", Conditions: []segments.EventCondition{{Kind: "pages", N: 1, Pattern: "/a"}}}
	if _, err := s.SaveEventSegment(ctx, "fact-events-example-com", "Read /a", "", seg); err != nil {
		t.Fatal(err)
	}
	list, err := s.SaveEventSegment(ctx, "fact-events-example-com", "read /A", "visitors", seg)
	if err != nil || len(list) != 1 || list[0].V != 2 || list[0].Segment == nil || list[0].Scope != "visitors" {
		t.Fatalf("replace by name: %+v %v", list, err)
	}
	if _, err := os.Stat(s.workspace + "/" + SegmentsDir + "/events/fact-events-example-com.json"); err != nil {
		t.Fatal(err)
	}
	// A v1 save beside it still reads as v1.
	d := segments.Definition{Match: "all", Conditions: []segments.Condition{{Field: "device", Op: "is", Values: []string{"mobile"}}}}
	if _, err := s.SaveSegment(ctx, "site", SavedSegment{Name: "Mobile", Definition: d}); err != nil {
		t.Fatal(err)
	}
	v1, err := s.ListSavedSegments(ctx, "site")
	if err != nil || len(v1) != 1 || v1[0].V != 0 || v1[0].Segment != nil || v1[0].Definition.Conditions[0].Field != "device" {
		t.Fatalf("v1 list = %+v %v", v1, err)
	}
	got, err := s.ListSavedEventSegments(ctx, "fact-events-example-com")
	if err != nil || len(got) != 1 || got[0].Name != "read /A" || got[0].Segment.Conditions[0].Pattern != "/a" {
		t.Fatalf("v2 list = %+v %v", got, err)
	}
	if _, err := s.SaveEventSegment(ctx, "other-source", "x", "", seg); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unknown source: %v, want not exist", err)
	}
	if _, err := s.ListSavedEventSegments(ctx, "../site"); !IsSegmentRequestError(err) {
		t.Fatalf("bad source: %v, want a request error", err)
	}
	bad := segments.EventSegment{Conditions: []segments.EventCondition{{Kind: "ip"}}}
	if _, err := s.SaveEventSegment(ctx, "fact-events-example-com", "x", "", bad); !IsSegmentRequestError(err) {
		t.Fatalf("bad kind: %v, want a request error", err)
	}
	if _, err := s.SaveEventSegment(ctx, "fact-events-example-com", "", "", seg); !IsSegmentRequestError(err) {
		t.Fatalf("empty name: %v", err)
	}
	list, err = s.DeleteEventSegment(ctx, "fact-events-example-com", "READ /a")
	if err != nil || len(list) != 0 {
		t.Fatalf("delete: %+v %v", list, err)
	}
}

// Review of c0b0c148: no v1 route reaches a v2 list, and a list at the
// first v2 key (events-<source>) is read once and moved by the next write.
func TestSavedEventSegmentsKeyApart(t *testing.T) {
	s, _ := segService(t)
	ctx := context.Background()
	s.WithEventExtracts(func(context.Context) ([]EventExtract, error) {
		return []EventExtract{{Key: "src", Title: "example.com", Domain: "example.com",
			Rows: [][]string{{"example.com", "v1", "s1", "1764547200", "pageview", "/a", "", "FI", "mobile", ""}}}}, nil
	})
	dir := s.workspace + "/" + SegmentsDir
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	legacy := `{"segments":[{"name":"Old","v":2,"segment":{"match":"all","conditions":[{"kind":"pages","n":1}]}}]}`
	if err := os.WriteFile(dir+"/events-src.json", []byte(legacy), 0o644); err != nil {
		t.Fatal(err)
	}
	list, err := s.ListSavedEventSegments(ctx, "src")
	if err != nil || len(list) != 1 || list[0].Name != "Old" {
		t.Fatalf("legacy list = %+v %v", list, err)
	}
	seg := segments.EventSegment{Match: "all", Conditions: []segments.EventCondition{{Kind: "pages", N: 2}}}
	if list, err = s.SaveEventSegment(ctx, "src", "New", "", seg); err != nil || len(list) != 2 {
		t.Fatalf("save beside the legacy one: %+v %v", list, err)
	}
	if _, err := os.Stat(dir + "/events/src.json"); err != nil {
		t.Fatalf("the new key was not written: %v", err)
	}
	// v1 routes: the old and the new key are no dashboard.
	for _, slug := range []string{"events-src", "events/src", "sources/mappings"} {
		if _, err := s.ListSavedSegments(ctx, slug); err == nil {
			t.Errorf("v1 list %q answered", slug)
		}
		if _, err := s.DeleteSegment(ctx, slug, "Old"); err == nil {
			t.Errorf("v1 delete %q answered", slug)
		}
	}
	if list, _ = s.ListSavedEventSegments(ctx, "src"); len(list) != 2 {
		t.Fatalf("after the v1 attempts: %+v", list)
	}
	// A full list names the list, not a dashboard.
	for i := 0; i < MaxSavedSegments-2; i++ {
		if _, err := s.SaveEventSegment(ctx, "src", fmt.Sprintf("s%d", i), "", seg); err != nil {
			t.Fatal(err)
		}
	}
	_, err = s.SaveEventSegment(ctx, "src", "one more", "", seg)
	if !IsSegmentRequestError(err) || strings.Contains(err.Error(), "dashboard") {
		t.Fatalf("full: %v", err)
	}
}

// A segment scoped to the same session: saved and read back with its
// scope; refused on a source with no session column, where a session is
// only a visitor's day. The flag survives the packed JSON.
func TestEventSegmentWithin(t *testing.T) {
	s, _ := segService(t)
	ctx := context.Background()
	row := []string{"example.com", "v1", "s1", "1764547200", "pageview", "/a", "", "FI", "mobile", ""}
	packed, err := json.Marshal(EventExtract{Key: "map-db-t", Title: "t", NoSession: true, Rows: [][]string{row}})
	if err != nil {
		t.Fatal(err)
	}
	var mapped EventExtract
	if err := json.Unmarshal(packed, &mapped); err != nil || !mapped.NoSession {
		t.Fatalf("NoSession lost in JSON: %+v %v", mapped, err)
	}
	s.WithEventExtracts(func(context.Context) ([]EventExtract, error) {
		return []EventExtract{{Key: "src", Title: "example.com", Domain: "example.com", Rows: [][]string{row}}, mapped}, nil
	})
	srcs, err := s.EventSources(ctx)
	if err != nil || len(srcs) != 2 || !srcs[0].Sessions || srcs[1].Sessions {
		t.Fatalf("sources: %+v %v", srcs, err)
	}
	seg := segments.EventSegment{Match: "all", Within: "session", Conditions: []segments.EventCondition{{Kind: "pages", N: 1}}}
	list, err := s.SaveEventSegment(ctx, "src", "Same session", "", seg)
	if err != nil || list[0].Segment.Within != "session" {
		t.Fatalf("save: %+v %v", list, err)
	}
	got, err := s.ListSavedEventSegments(ctx, "src")
	if err != nil || got[0].Segment.Within != "session" {
		t.Fatalf("read back: %+v %v", got, err)
	}
	if _, err := s.SaveEventSegment(ctx, "map-db-t", "x", "", seg); !IsSegmentRequestError(err) {
		t.Fatalf("save on a table with no session column: %v", err)
	}
	if _, err := s.QueryEventSegments(ctx, "map-db-t", segments.EventRequest{Segments: []segments.EventSegment{seg}}); !IsSegmentRequestError(err) {
		t.Fatalf("query on a table with no session column: %v", err)
	}
	seg.Within = "7d"
	if _, err := s.QueryEventSegments(ctx, "map-db-t", segments.EventRequest{Segments: []segments.EventSegment{seg}}); err != nil {
		t.Fatalf("7 days on a table with no session column: %v", err)
	}
}

// A sequence saved and read back with its steps, window and scope; its
// steps answer as one row each. In one session it is refused on a table
// with no session column, as the When chip is.
func TestEventSegmentSequence(t *testing.T) {
	s, _ := segService(t)
	ctx := context.Background()
	rows := [][]string{
		{"example.com", "v1", "s1", "1764547200", "pageview", "/a", "", "", "", ""},
		{"example.com", "v1", "s1", "1764547260", "pageview", "/b/1", "", "", "", ""},
	}
	s.WithEventExtracts(func(context.Context) ([]EventExtract, error) {
		return []EventExtract{
			{Key: "src", Title: "example.com", Domain: "example.com", Rows: rows},
			{Key: "map-db-t", Title: "t", NoSession: true, Rows: rows},
		}, nil
	})
	sq := segments.EventCondition{Kind: "sequence", Window: "7d", Scope: "session", Steps: []segments.SeqStep{
		{Kind: "pages", Pattern: "/a"}, {Kind: "pages", Pattern: "/b/*"},
	}}
	seg := segments.EventSegment{Match: "all", Conditions: []segments.EventCondition{sq}}
	if _, err := s.SaveEventSegment(ctx, "src", "Funnel", "", seg); err != nil {
		t.Fatalf("save: %v", err)
	}
	got, err := s.ListSavedEventSegments(ctx, "src")
	if err != nil || len(got) != 1 || len(got[0].Segment.Conditions[0].Steps) != 2 || got[0].Segment.Conditions[0].Window != "7d" {
		t.Fatalf("read back: %+v %v", got, err)
	}
	res, err := s.QueryEventSegments(ctx, "src", segments.EventRequest{Next: true, Segments: []segments.EventSegment{seg}})
	if err != nil || res.Segments[0].Visitors != 1 || len(res.Segments[0].Steps) != 2 {
		t.Fatalf("query: %+v %v", res, err)
	}
	if _, err := s.QueryEventSegments(ctx, "map-db-t", segments.EventRequest{Segments: []segments.EventSegment{seg}}); !IsSegmentRequestError(err) {
		t.Fatalf("session sequence on a table with no session column: %v", err)
	}
	sq.Scope = ""
	seg.Conditions[0] = sq
	if _, err := s.QueryEventSegments(ctx, "map-db-t", segments.EventRequest{Segments: []segments.EventSegment{seg}}); err != nil {
		t.Fatalf("sequence in 7 days on a table with no session column: %v", err)
	}
}
