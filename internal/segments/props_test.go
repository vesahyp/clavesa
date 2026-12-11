package segments

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func pe(v string, t int64, name string, props map[string]string) Event {
	return Event{V: v, S: v + "-s", T: t, E: name, P: "/", Props: props}
}

func TestPropFilterOps(t *testing.T) {
	p := map[string]string{"name": "signin", "from": "metsa_hakkuut"}
	cases := []struct {
		f    PropFilter
		want bool
	}{
		{PropFilter{Key: "name", Op: "is", Values: []string{"map", "signin"}}, true},
		{PropFilter{Key: "name", Op: "is", Values: []string{"map"}}, false},
		{PropFilter{Key: "name", Op: "is_not", Values: []string{"map"}}, true},
		{PropFilter{Key: "name", Op: "is_not", Values: []string{"signin"}}, false},
		{PropFilter{Key: "base", Op: "is_not", Values: []string{"x"}}, true}, // a missing key is "not x"
		{PropFilter{Key: "name", Op: "contains", Values: []string{"gn"}}, true},
		{PropFilter{Key: "base", Op: "contains", Values: []string{""}}, false},
		{PropFilter{Key: "name", Op: "not_contains", Values: []string{"gn"}}, false},
		{PropFilter{Key: "name", Op: "not_contains", Values: []string{"zz"}}, true},
		{PropFilter{Key: "name", Op: "starts_with", Values: []string{"sig"}}, true},
		{PropFilter{Key: "name", Op: "starts_with", Values: []string{"ign"}}, false},
		{PropFilter{Key: "from", Op: "matches", Values: []string{`^metsa_\w+$`}}, true},
		{PropFilter{Key: "from", Op: "matches", Values: []string{`^sieni`}}, false},
		{PropFilter{Key: "name", Op: "set", Values: nil}, true},
		{PropFilter{Key: "base", Op: "set", Values: nil}, false},
		{PropFilter{Key: "base", Op: "not_set", Values: nil}, true},
	}
	for _, c := range cases {
		if err := c.f.validate(); err != nil {
			t.Errorf("%+v: %v", c.f, err)
		}
		if got := c.f.pass(p); got != c.want {
			t.Errorf("%+v on %v = %v, want %v", c.f, p, got, c.want)
		}
	}
	for _, bad := range []PropFilter{
		{Key: "", Op: "is", Values: []string{"x"}}, {Key: "k", Op: "is", Values: nil}, {Key: "k", Op: "set", Values: []string{"x"}},
		{Key: "k", Op: "like", Values: []string{"x"}}, {Key: "k", Op: "matches", Values: []string{"("}}, {Key: "k", Op: "matches", Values: []string{"a", "b"}},
	} {
		if bad.validate() == nil {
			t.Errorf("%+v passed validation", bad)
		}
	}
}

// Every operator has its SQL form, with each value bound and none in the text.
func TestPropFilterSQLEveryOp(t *testing.T) {
	for _, op := range PropOps {
		f := PropFilter{Key: "name", Op: op}
		switch op {
		case "set", "not_set":
		case "matches":
			f.Values = []string{"^sign"}
		default:
			f.Values = []string{"50%_off", "map"}
		}
		sql, args := PropFilterSQL(f, "q")
		if sql == "" {
			t.Fatalf("%s has no SQL form", op)
		}
		if strings.Count(sql, "?") != len(args) {
			t.Errorf("%s: %d placeholders, %d args: %s", op, strings.Count(sql, "?"), len(args), sql)
		}
		if strings.Contains(sql, "name") || strings.Contains(sql, "map") || strings.Contains(sql, "50") {
			t.Errorf("%s: a value is in the SQL text: %s", op, sql)
		}
		t.Logf("%-12s %s %v", op, sql, args)
	}
	sql, args := PropFilterSQL(PropFilter{Key: "k", Op: "contains", Values: []string{`50%_off\x`}}, "q")
	if !strings.Contains(sql, `LIKE ? ESCAPE '\'`) || args[1] != `%50\%\_off\\x%` {
		t.Errorf("LIKE not escaped: %s %v", sql, args)
	}
	if sql, _ := PropFilterSQL(PropFilter{Key: "k", Op: "is", Values: []string{"a"}}, "q"); sql != "element_at(q, ?) IN (?)" {
		t.Errorf("is: %s", sql)
	}
}

// The funnel of mockup B: screen where name is signin, then signin, then
// screen where name is map.
func TestFunnelWithWhereFilters(t *testing.T) {
	t0 := ts("2026-12-01", 0)
	scr := func(v string, at int64, name string) Event {
		return pe(v, at, "screen", map[string]string{"name": name})
	}
	si := func(v string, at int64, m string) Event { return pe(v, at, "signin", map[string]string{"method": m}) }
	evs := []Event{
		scr("a", t0, "signin"), si("a", t0+10, "google"), scr("a", t0+20, "map"), // all three
		scr("b", t0, "signin"), si("b", t0+10, "code"), // no map
		scr("c", t0, "map"), si("c", t0+10, "google"), scr("c", t0+20, "signin"), // map before, signin screen last
		scr("d", t0, "signin"), scr("d", t0+5, "map"), // never signed in
	}
	where := func(n string) []PropFilter { return []PropFilter{{Key: "name", Op: "is", Values: []string{n}}} }
	c := seq("", "", SeqStep{Kind: "event", Name: "screen", Props: where("signin")}, SeqStep{Kind: "event", Name: "signin"},
		SeqStep{Kind: "event", Name: "screen", Props: where("map")})
	ds := NewEventDataset(evs, "", nil)
	r, err := ds.Evaluate(context.Background(), EventRequest{Start: "2026-12-01", End: "2026-12-31", Segments: []EventSegment{{Conditions: []EventCondition{c}}}})
	if err != nil {
		t.Fatal(err)
	}
	got := []int{}
	for _, s := range r.Segments[0].Steps {
		got = append(got, s.Visitors)
	}
	if r.Segments[0].Visitors != 1 || len(got) != 3 || got[0] != 4 || got[1] != 2 || got[2] != 1 {
		t.Errorf("funnel = %v, size %d; want [4 2 1], 1", got, r.Segments[0].Visitors)
	}
	// Without the filters step 1 and step 3 are the same event: c's map
	// screen then counts as step 1.
	plain := seq("", "", SeqStep{Kind: "event", Name: "screen"}, SeqStep{Kind: "event", Name: "signin"}, SeqStep{Kind: "event", Name: "screen"})
	if n := seqSize(t, evs, plain); n != 2 {
		t.Errorf("plain funnel = %d, want 2", n)
	}
	// A segment saved with the old prop + values reads the same.
	old := EventCondition{Kind: "event", Name: "signin", Prop: "method", Values: []string{"google"}}
	neu := EventCondition{Kind: "event", Name: "signin", Props: []PropFilter{{Key: "method", Op: "is", Values: []string{"google"}}}}
	if a, b := seqSizeCond(t, evs, old), seqSizeCond(t, evs, neu); a != 2 || b != 2 {
		t.Errorf("legacy %d, props %d; want 2, 2", a, b)
	}
}

func seqSizeCond(t *testing.T, evs []Event, c EventCondition) int {
	t.Helper()
	return seqSize(t, evs, c)
}

// The drill of mockup A: an event's values, each counted as the segment
// with it added.
func TestDrillValues(t *testing.T) {
	t0 := ts("2026-12-01", 0)
	scr := func(v string, at int64, name string) Event {
		return pe(v, at, "screen", map[string]string{"name": name})
	}
	evs := []Event{scr("a", t0, "signin"), scr("a", t0+1, "map"), pe("a", t0+2, "lang", map[string]string{"v": "fi"}), scr("b", t0, "signin"), scr("c", t0, "paywall"), pe("d", t0, "lang", nil)}
	ds := NewEventDataset(evs, "", nil)
	r, err := ds.Evaluate(context.Background(), EventRequest{Start: "2026-12-01", End: "2026-12-31", Values: &ValuesFor{Name: "screen"}, Segments: []EventSegment{{}}})
	if err != nil {
		t.Fatal(err)
	}
	v := r.Segments[0].Values
	if v == nil || v.Any.Visitors != 3 || len(v.Keys) != 1 || v.Keys[0].Key != "name" {
		t.Fatalf("drill = %+v", v)
	}
	got := map[string]int{}
	for _, x := range v.Keys[0].Values {
		got[x.Value] = x.Visitors
		if x.Condition == nil || len(x.Condition.Props) != 1 || x.Condition.Props[0].Values[0] != x.Value {
			t.Errorf("%s: candidate %+v", x.Value, x.Condition)
		}
	}
	if got["signin"] != 2 || got["map"] != 1 || got["paywall"] != 1 || v.Keys[0].Values[0].Value != "signin" {
		t.Errorf("values = %v", got)
	}
	// In an ordered segment the values are next steps.
	c := seq("", "", SeqStep{Kind: "event", Name: "screen", Props: []PropFilter{{Key: "name", Op: "is", Values: []string{"signin"}}}}, SeqStep{Kind: "event", Name: "screen"})
	r, err = ds.Evaluate(context.Background(), EventRequest{Start: "2026-12-01", End: "2026-12-31", Values: &ValuesFor{Name: "lang"}, Segments: []EventSegment{{Conditions: []EventCondition{c}}}})
	if err != nil {
		t.Fatal(err)
	}
	if v := r.Segments[0].Values; v == nil || v.Any.Step == nil || v.Any.Visitors != 1 || len(v.Keys) != 1 || v.Keys[0].Values[0].Step == nil || v.Keys[0].Values[0].Visitors != 1 {
		t.Errorf("ordered drill = %+v", v)
	}
}

// An event that narrows nothing stays in the sheet when it has property
// values: after "screen where name is signin", "Did screen" keeps
// everyone, and its values (map) still narrow.
func TestNextKeepsEventWithProps(t *testing.T) {
	t0 := ts("2026-12-01", 0)
	scr := func(v string, at int64, name string) Event {
		return pe(v, at, "screen", map[string]string{"name": name})
	}
	evs := []Event{scr("a", t0, "signin"), scr("a", t0+1, "map"), scr("b", t0, "signin"), pe("b", t0+2, "lang", nil)}
	ds := NewEventDataset(evs, "", nil)
	seg := EventSegment{Conditions: []EventCondition{{Kind: "event", N: 1, Name: "screen", Props: []PropFilter{{Key: "name", Op: "is", Values: []string{"signin"}}}}}}
	r, err := ds.Evaluate(context.Background(), EventRequest{Start: "2026-12-01", End: "2026-12-31", Next: true, Segments: []EventSegment{seg}})
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, c := range r.Segments[0].Next {
		if c.Condition != nil && c.Condition.Name == "screen" && len(c.Condition.Props) == 0 {
			found = c.Visitors == 2
		}
		if c.Condition != nil && c.Condition.Name == "lang" && c.Visitors != 1 {
			t.Errorf("lang = %d", c.Visitors)
		}
	}
	if !found {
		t.Errorf("Did screen (2, narrows nothing, has values) is not a candidate: %+v", r.Segments[0].Next)
	}
}

// Mockup C: step 2 "signin" split by method, each value with how many
// reach step 3. A visitor with two methods counts under both.
func TestSplitStep(t *testing.T) {
	t0 := ts("2026-12-01", 0)
	scr := func(v string, at int64, name string) Event {
		return pe(v, at, "screen", map[string]string{"name": name})
	}
	si := func(v string, at int64, m string) Event { return pe(v, at, "signin", map[string]string{"method": m}) }
	evs := []Event{
		scr("a", t0, "signin"), si("a", t0+1, "google"), scr("a", t0+2, "map"),
		scr("b", t0, "signin"), si("b", t0+1, "code"),
		scr("c", t0, "signin"), si("c", t0+1, "google"), si("c", t0+2, "code"), scr("c", t0+3, "map"),
		scr("d", t0, "map"),
	}
	where := func(n string) []PropFilter { return []PropFilter{{Key: "name", Op: "is", Values: []string{n}}} }
	c := seq("", "", SeqStep{Kind: "event", Name: "screen", Props: where("signin")}, SeqStep{Kind: "event", Name: "signin", Split: "method"},
		SeqStep{Kind: "event", Name: "screen", Props: where("map")})
	ds := NewEventDataset(evs, "", nil)
	r, err := ds.Evaluate(context.Background(), EventRequest{Start: "2026-12-01", End: "2026-12-31", Segments: []EventSegment{{Conditions: []EventCondition{c}}}})
	if err != nil {
		t.Fatal(err)
	}
	st := r.Segments[0].Steps
	if len(st) != 3 || st[1].Visitors != 3 || st[2].Visitors != 2 || st[0].Split != nil || st[2].Split != nil {
		t.Fatalf("steps = %+v", st)
	}
	got := map[string][2]int{}
	for _, x := range st[1].Split {
		got[x.Value] = [2]int{x.Visitors, x.Last}
	}
	if got["google"] != [2]int{2, 2} || got["code"] != [2]int{2, 1} || len(got) != 2 {
		t.Errorf("split = %v", got)
	}
	// A plain event condition splits too.
	plain := EventSegment{Conditions: []EventCondition{{Kind: "event", N: 1, Name: "signin", Split: "method"}, {Kind: "event", N: 1, Name: "screen", Props: where("map")}}}
	r, err = ds.Evaluate(context.Background(), EventRequest{Start: "2026-12-01", End: "2026-12-31", Segments: []EventSegment{plain}})
	if err != nil {
		t.Fatal(err)
	}
	if s := r.Segments[0].Steps[0].Split; len(s) != 2 || s[0].Visitors != 2 || s[0].Last+s[1].Last != 3 {
		t.Errorf("plain split = %+v", s)
	}
	for _, bad := range []EventSegment{
		{Conditions: []EventCondition{{Kind: "pages", Split: "x"}}},
		{Conditions: []EventCondition{{Kind: "event", Name: "a", Split: "x"}, {Kind: "event", Name: "b", Split: "y"}}},
	} {
		if ValidateEventRequest(EventRequest{Segments: []EventSegment{bad}}) == nil {
			t.Errorf("%+v passed", bad)
		}
	}
}

// Review finding 1 (run safety): a heavy "matches" pattern on every event
// in every count. The request either answers within its deadline or stops
// with the deadline error; it never runs on after it.
func TestHeavyRegexStopsAtDeadline(t *testing.T) {
	const pattern = `^(a|aa|aaa)*[a-z]{1,60}[a-z0-9]{1,60}(b|c|d|e)+zz$`
	t0 := ts("2026-12-01", 0)
	long := strings.Repeat("a", 90) + "x"
	var evs []Event
	for v := 0; v < 3000; v++ {
		id := fmt.Sprintf("v%d", v)
		for k := 0; k < 20; k++ {
			evs = append(evs, pe(id, t0+int64(k), "screen", map[string]string{"name": long, "method": fmt.Sprint(k % 3)}))
		}
	}
	ds := NewEventDataset(evs, "", nil)
	f := []PropFilter{{Key: "name", Op: "matches", Values: []string{pattern}}}
	c := seq("", "", SeqStep{Kind: "event", Name: "screen"}, SeqStep{Kind: "event", Name: "screen", Props: f, Split: "method"}, SeqStep{Kind: "event", Name: "screen"})
	req := EventRequest{Start: "2026-12-01", End: "2026-12-31", Next: true, Values: &ValuesFor{Name: "screen"}, Segments: []EventSegment{{Conditions: []EventCondition{c}}}}
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	began := time.Now()
	_, err := ds.Evaluate(ctx, req)
	took := time.Since(began)
	if took > 2*time.Second {
		t.Fatalf("the request ran %s, past its 1.5 s deadline", took)
	}
	if err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want nil or the deadline", err)
	}
	t.Logf("took %s, err %v", took, err)

	// A pattern over 100 characters, or a second "matches" filter, is refused.
	tooLong := req
	tooLong.Segments = []EventSegment{{Conditions: []EventCondition{{Kind: "event", Name: "screen", Props: []PropFilter{{Key: "name", Op: "matches", Values: []string{strings.Repeat("a", 101)}}}}}}}
	if ValidateEventRequest(tooLong) == nil {
		t.Error("a 101-character pattern passed")
	}
	two := req
	two.Segments = []EventSegment{{Conditions: []EventCondition{c, {Kind: "event", Name: "screen", Props: f}}}}
	if err := ValidateEventRequest(two); err == nil || !strings.Contains(err.Error(), "matches regex") {
		t.Errorf("two matches filters: err = %v", err)
	}
	// compileRequest leaves the caller's request as it was.
	if c.Steps[1].Props[0].re != nil {
		t.Error("compileRequest changed the caller's filter")
	}
}
