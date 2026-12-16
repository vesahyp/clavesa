package segments

import (
	"context"
	"testing"
)

func membersOf(t *testing.T, ds *EventDataset, seg EventSegment) *EventMembers {
	t.Helper()
	res, err := ds.Evaluate(context.Background(), EventRequest{Start: "2026-12-01", End: "2026-12-01", Scope: "people", Members: true, Segments: []EventSegment{seg}})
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
	m := membersOf(t, ds, EventSegment{})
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
	m = membersOf(t, ds, paid)
	if len(m.Rows) != 2 || m.Rows[0].ID != "A" || m.Rows[1].ID != "C" || !m.Rows[1].NoVisit {
		t.Errorf("plan is paid: %+v", m.Rows)
	}
}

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
	m := membersOf(t, ds, EventSegment{})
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
