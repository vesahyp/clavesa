package segments

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func membersOf(t *testing.T, ds *EventDataset, seg EventSegment, opts ...func(*EventRequest)) *EventMembers {
	t.Helper()
	req := EventRequest{Start: "2026-12-01", End: "2026-12-01", Scope: "people", Members: true, Segments: []EventSegment{seg}}
	for _, o := range opts {
		o(&req)
	}
	res, err := ds.Evaluate(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if res.Segments[0].Members == nil {
		t.Fatal("no members in the answer")
	}
	return res.Segments[0].Members
}

func TestMembers(t *testing.T) {
	ds := peopleDataset()
	ds.SetUserFields([]string{"email", "plan"}, map[string][]string{
		"A": {"a@example.com", "paid"},
		"B": {"b@example.com", "free"},
		"C": {"c@example.com", "paid"},
	})

	// All people: A (3 sessions: s1, s2 on b1, s3 on b2, s4 on b3: 4),
	// B (s4), then C apart with no visit. b3 and b4's anonymous hits are
	// no member.
	m := membersOf(t, ds, EventSegment{}, all)
	if len(m.Columns) != 2 || m.Columns[0] != "email" {
		t.Fatalf("columns %v", m.Columns)
	}
	ids := []string{}
	for _, r := range m.Rows {
		ids = append(ids, r.ID)
	}
	if len(m.Rows) != 3 || ids[0] != "A" || ids[1] != "B" || ids[2] != "C" {
		t.Fatalf("members %v, want A, B, C", ids)
	}
	a, b, c := m.Rows[0], m.Rows[1], m.Rows[2]
	if a.Visits != 4 || a.NoVisit || a.Fields[0] != "a@example.com" {
		t.Errorf("A: %+v", a)
	}
	if a.LastVisit != "2026-12-01 05:00" {
		t.Errorf("A last visit %q", a.LastVisit)
	}
	if b.Visits != 1 || b.LastVisit != "2026-12-01 06:00" {
		t.Errorf("B: %+v", b)
	}
	if !c.NoVisit || c.Visits != 0 || c.LastVisit != "" || c.Fields[0] != "c@example.com" {
		t.Errorf("C: %+v", c)
	}

	// Plan is paid: A, and C apart.
	paid := EventSegment{Conditions: []EventCondition{{Kind: "attr", Field: PlanField, Values: []string{"paid"}}}}
	m = membersOf(t, ds, paid, all)
	if len(m.Rows) != 2 || m.Rows[0].ID != "A" || m.Rows[1].ID != "C" || !m.Rows[1].NoVisit {
		t.Errorf("plan is paid: %+v", m.Rows)
	}

	// A request (the page) gets the members with a visit; the no-visit
	// accounts are a count only.
	m = membersOf(t, ds, paid)
	if len(m.Rows) != 1 || m.Rows[0].ID != "A" || m.Visited != 1 || m.NoVisit != 1 {
		t.Errorf("plan is paid, the page: %d visited, %d no visit, rows %+v", m.Visited, m.NoVisit, m.Rows)
	}
}

// all is the CLI's request: every member, no cap.
func all(r *EventRequest) { r.AllMembers = true }

// The last visit is up to the range's end, also from before the range:
// an account that visited earlier is a no-visit member with a last visit.
func TestMembersLastVisitBeforeRange(t *testing.T) {
	evs := []Event{
		{V: "b1", S: "s1", T: ts("2026-11-20", 9), E: "pageview", P: "/", Pn: "C"},
		{V: "b2", S: "s2", T: ts("2026-12-01", 1), E: "pageview", P: "/", Pn: "A"},
		{V: "b2", S: "s3", T: ts("2026-12-02", 1), E: "pageview", P: "/", Pn: "A"},
	}
	ds := NewEventDataset(evs, "", nil)
	ds.SetUsers(map[string]string{"A": "paid", "C": "paid"})
	m := membersOf(t, ds, EventSegment{}, all)
	if len(m.Rows) != 2 {
		t.Fatalf("rows %+v", m.Rows)
	}
	if m.Rows[0].ID != "A" || m.Rows[0].LastVisit != "2026-12-01 01:00" {
		t.Errorf("A: %+v (the visit after the range must not count)", m.Rows[0])
	}
	if m.Rows[1].ID != "C" || !m.Rows[1].NoVisit || m.Rows[1].LastVisit != "2026-11-20 09:00" {
		t.Errorf("C: %+v", m.Rows[1])
	}
	if len(m.Columns) != 0 || len(m.Rows[0].Fields) != 0 {
		t.Errorf("no user fields: columns %v", m.Columns)
	}
}

func TestMembersOnlyPeople(t *testing.T) {
	if err := ValidateEventRequest(EventRequest{Members: true, Segments: []EventSegment{{}}}); err == nil {
		t.Error("members in scope visitors: no error")
	}
}

// A page over MaxMembersBytes is cut in the response, with the totals
// of the whole list; AllMembers (the CLI) keeps every member.
func TestMembersSizeCap(t *testing.T) {
	users := map[string]string{}
	fields := map[string][]string{}
	cols := make([]string, MaxMemberFields)
	for j := range cols {
		cols[j] = fmt.Sprintf("c%d", j)
	}
	long := strings.Repeat(`"<x`, MaxValueLen/3)
	evs := []Event{}
	for i := 0; i < 1500; i++ {
		id := fmt.Sprintf("u%04d", i)
		users[id] = "paid"
		evs = append(evs, Event{V: "b" + id, S: "s" + id, T: ts("2026-12-01", 1), E: "pageview", P: "/", Pn: id})
		f := make([]string, len(cols))
		for j := range f {
			f[j] = long
		}
		fields[id] = f
	}
	ds := NewEventDataset(evs, "", nil)
	ds.SetUsers(users)
	ds.SetUserFields(cols, fields)
	m := membersOf(t, ds, EventSegment{}, func(r *EventRequest) { r.MembersLimit = MaxMembers })
	if !m.Truncated || len(m.Rows) == 0 || len(m.Rows) >= 1500 {
		t.Fatalf("truncated %v, %d rows", m.Truncated, len(m.Rows))
	}
	if m.Visited != 1500 || m.NoVisit != 0 {
		t.Errorf("totals %d + %d, want 1500 + 0", m.Visited, m.NoVisit)
	}
	size := 0
	for _, r := range m.Rows {
		size += wireSize(r)
	}
	if size > MaxMembersBytes {
		t.Errorf("%d bytes > %d", size, MaxMembersBytes)
	}
	// The measure covers the envelope: the JSON, then that JSON as a
	// JSON string.
	b, _ := json.Marshal(m.Rows)
	env, _ := json.Marshal(string(b))
	if len(env) > size+len(m.Rows)+2 {
		t.Errorf("envelope %d bytes, measured %d", len(env), size)
	}

	res, err := ds.Evaluate(context.Background(), EventRequest{Start: "2026-12-01", End: "2026-12-01", Scope: "people", Members: true, AllMembers: true, Segments: []EventSegment{{}}})
	if err != nil {
		t.Fatal(err)
	}
	if all := res.Segments[0].Members; all.Truncated || len(all.Rows) != 1500 {
		t.Errorf("AllMembers: truncated %v, %d rows", all.Truncated, len(all.Rows))
	}
	// AllMembers never comes from a request body.
	var req EventRequest
	_ = json.Unmarshal([]byte(`{"members":true,"AllMembers":true,"all_members":true}`), &req)
	if req.AllMembers {
		t.Error("AllMembers set from JSON")
	}
}

// TestSignInStart: in scope people the answer gives the day of the first
// sign-in in the data, so the page can say what "no visit" means when
// sign-in tracking began inside the range (ADR-042, amended 2026-12-18).
// Only an auth event of a person counts: a person on an earlier event
// comes from the identity rule's backfill, not from a sign-in.
func TestSignInStart(t *testing.T) {
	evs := []Event{
		{V: "b1", S: "s0", T: ts("2026-11-20", 1), E: "pageview", P: "/", Pn: "A"},
		{V: "b9", S: "s9", T: ts("2026-11-21", 1), E: "auth", P: "/app"},
		{V: "b1", S: "s1", T: ts("2026-12-13", 1), E: "auth", P: "/app", Pn: "A"},
		{V: "b1", S: "s2", T: ts("2026-12-14", 1), E: "auth", P: "/app", Pn: "A"},
	}
	ds := NewEventDataset(evs, "", nil)
	ds.SetUsers(map[string]string{"A": "paid", "C": "paid"})
	eval := func(scope string) *EventResult {
		t.Helper()
		res, err := ds.Evaluate(context.Background(), EventRequest{Start: "2026-11-19", End: "2026-12-18", Scope: scope, Members: scope == "people", Segments: []EventSegment{{}}})
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	if got := eval("people").SignInStart; got != "2026-12-13" {
		t.Errorf("people: sign_in_start %q, want 2026-12-13", got)
	}
	if got := eval("visitors").SignInStart; got != "" {
		t.Errorf("visitors: sign_in_start %q, want none", got)
	}
	none := NewEventDataset([]Event{{V: "b1", S: "s1", T: ts("2026-12-01", 1), E: "pageview", P: "/"}}, "", nil)
	none.SetUsers(map[string]string{"C": "paid"})
	res, err := none.Evaluate(context.Background(), EventRequest{Start: "2026-11-19", End: "2026-12-18", Scope: "people", Segments: []EventSegment{{}}})
	if err != nil {
		t.Fatal(err)
	}
	if res.SignInStart != "" {
		t.Errorf("no sign-in in the data: sign_in_start %q, want none", res.SignInStart)
	}
	if got := eval("people").NoVisitMeaning(); got != "not seen signed in since 2026-12-13, when sign-in tracking began" {
		t.Errorf("meaning inside the range: %q", got)
	}
	if got := res.NoVisitMeaning(); got != "not seen signed in: the data has no sign-in yet" {
		t.Errorf("meaning with no sign-in: %q", got)
	}
	early := &EventResult{Range: Range{Start: "2026-12-14"}, SignInStart: "2026-12-13"}
	if got := early.NoVisitMeaning(); got != "with no visit in this range" {
		t.Errorf("meaning before the range: %q", got)
	}
	b, _ := json.Marshal(eval("people"))
	if !strings.Contains(string(b), `"sign_in_start":"2026-12-13"`) {
		t.Errorf("JSON has no sign_in_start: %s", b)
	}
}

// The page gets one page of the members with a visit, in the order it
// asks; members_limit is capped; the no-visit accounts never come.
func TestMembersPages(t *testing.T) {
	users := map[string]string{}
	fields := map[string][]string{}
	evs := []Event{}
	// u000..u119 visit, u000 once, u001 twice, ... (i%7)+1 sessions;
	// n000..n299 never visit.
	for i := 0; i < 120; i++ {
		id := fmt.Sprintf("u%03d", i)
		users[id] = "paid"
		fields[id] = []string{fmt.Sprintf("%s@example.com", id)}
		for j := 0; j <= i%7; j++ {
			evs = append(evs, Event{V: "b" + id, S: fmt.Sprintf("s%s-%d", id, j), T: ts("2026-12-01", j), E: "pageview", P: "/", Pn: id})
		}
	}
	for i := 0; i < 300; i++ {
		id := fmt.Sprintf("n%03d", i)
		users[id] = "paid"
		fields[id] = []string{id + "@example.com"}
	}
	ds := NewEventDataset(evs, "", nil)
	ds.SetUsers(users)
	ds.SetUserFields([]string{"email"}, fields)

	m := membersOf(t, ds, EventSegment{})
	if len(m.Rows) != MembersPageSize || m.Visited != 120 || m.NoVisit != 300 || m.Offset != 0 || m.Sort != "-visits" {
		t.Fatalf("page 0: %d rows, %d visited, %d no visit, offset %d, sort %q", len(m.Rows), m.Visited, m.NoVisit, m.Offset, m.Sort)
	}
	for i, r := range m.Rows {
		if r.NoVisit {
			t.Fatalf("row %d: a no-visit account on the page", i)
		}
		if i > 0 && r.Visits > m.Rows[i-1].Visits {
			t.Fatalf("row %d: not the most visits first", i)
		}
	}
	// Pages 0, 1, 2 hold the 120 members once each.
	seen := map[string]bool{}
	for p := 0; p < 3; p++ {
		pm := membersOf(t, ds, EventSegment{}, func(r *EventRequest) { r.MembersPage = p })
		if pm.Offset != p*MembersPageSize {
			t.Errorf("page %d: offset %d", p, pm.Offset)
		}
		for _, r := range pm.Rows {
			if seen[r.ID] {
				t.Errorf("page %d: %s again", p, r.ID)
			}
			seen[r.ID] = true
		}
	}
	if len(seen) != 120 {
		t.Errorf("3 pages hold %d members, want 120", len(seen))
	}
	// A page past the end is empty.
	if pm := membersOf(t, ds, EventSegment{}, func(r *EventRequest) { r.MembersPage = 1 << 40 }); len(pm.Rows) != 0 || pm.Offset != 120 {
		t.Errorf("past the end: %d rows, offset %d", len(pm.Rows), pm.Offset)
	}
	// Sort by a store column, up and down, across pages.
	up := membersOf(t, ds, EventSegment{}, func(r *EventRequest) { r.MembersSort = "email"; r.MembersPage = 1 })
	if up.Sort != "email" || up.Rows[0].Fields[0] != "u050@example.com" {
		t.Errorf("email ascending, page 1: sort %q, first %v", up.Sort, up.Rows[0].Fields)
	}
	down := membersOf(t, ds, EventSegment{}, func(r *EventRequest) { r.MembersSort = "-email" })
	if down.Rows[0].Fields[0] != "u119@example.com" {
		t.Errorf("email descending: first %v", down.Rows[0].Fields)
	}
	// An unknown key sorts by visits.
	if x := membersOf(t, ds, EventSegment{}, func(r *EventRequest) { r.MembersSort = "nope" }); x.Sort != "-visits" {
		t.Errorf("unknown key: sort %q", x.Sort)
	}
	// members_limit: the CSV asks for up to MaxMembers; more is an error.
	if x := membersOf(t, ds, EventSegment{}, func(r *EventRequest) { r.MembersLimit = MaxMembers }); len(x.Rows) != 120 {
		t.Errorf("limit %d: %d rows, want 120", MaxMembers, len(x.Rows))
	}
	bad := EventRequest{Scope: "people", Members: true, MembersLimit: MaxMembers + 1, Segments: []EventSegment{{}}}
	if err := ValidateEventRequest(bad); err == nil {
		t.Error("members_limit over MaxMembers: no error")
	}
	bad = EventRequest{Scope: "people", Members: true, MembersPage: -1, Segments: []EventSegment{{}}}
	if err := ValidateEventRequest(bad); err == nil {
		t.Error("members_page -1: no error")
	}
}
