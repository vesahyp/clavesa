package segments

import (
	"context"
	"fmt"
	"testing"
)

// The known-users scenario of ADR-041, as the pipeline hands it over:
// Pn is already set by the identity rule. Browser b1 (a phone) visits as
// a guest, then signs in as A: both sessions are A's, since b1 has one
// user. Browser b2 (a desktop) signs in as A. Browser b3 signs in as A,
// signs out and signs in as B: its rows with no aid stay anonymous (Pn
// ""). User C is paid and has no events. Browser b4 never signs in.
func peopleEvents() []Event {
	d := "2026-12-01"
	return []Event{
		{V: "b1", S: "s1", T: ts(d, 1), E: "pageview", P: "/", Device: "mobile", Pn: "A"},
		{V: "b1", S: "s2", T: ts(d, 3), E: "auth", P: "/app", Device: "mobile", Pn: "A"},
		{V: "b1", S: "s2", T: ts(d, 3), E: "pageview", P: "/app", Device: "mobile", Pn: "A"},
		{V: "b2", S: "s3", T: ts(d, 4), E: "auth", P: "/app", Device: "desktop", Pn: "A"},
		{V: "b2", S: "s3", T: ts(d, 4), E: "pageview", P: "/app", Device: "desktop", Pn: "A"},
		{V: "b3", S: "s4", T: ts(d, 5), E: "pageview", P: "/", Device: "desktop"},
		{V: "b3", S: "s4", T: ts(d, 5), E: "auth", P: "/app", Device: "desktop", Pn: "A"},
		{V: "b3", S: "s4", T: ts(d, 6), E: "auth", P: "/app", Device: "desktop", Pn: "B"},
		{V: "b4", S: "s5", T: ts(d, 7), E: "pageview", P: "/", Device: "mobile"},
	}
}

func peopleDataset() *EventDataset {
	ds := NewEventDataset(peopleEvents(), "", nil)
	ds.SetUsers(map[string]string{"A": "paid", "B": "free", "C": "paid"})
	return ds
}

func TestPeopleScope(t *testing.T) {
	ds := peopleDataset()
	if !ds.HasPeople() {
		t.Fatal("HasPeople: false")
	}
	all := EventSegment{}
	// Visitors: four browsers. People: A, B, the anonymous b3 and b4. C
	// has no visit in the range, so C is no person of it (NoVisit).
	if got := size(t, ds, "visitors", all); got != 4 {
		t.Errorf("visitors: %d, want 4", got)
	}
	if got := size(t, ds, "people", all); got != 4 {
		t.Errorf("people: %d, want 4 (A, B, b3, b4)", got)
	}
	paid := EventCondition{Kind: "attr", Field: PlanField, Values: []string{"paid"}}
	if got := size(t, ds, "people", EventSegment{Conditions: []EventCondition{paid}}); got != 1 {
		t.Errorf("plan is paid: %d people, want 1 (A; C has no visit)", got)
	}
	signed := EventCondition{Kind: "signed_in"}
	if got := size(t, ds, "people", EventSegment{Conditions: []EventCondition{signed}}); got != 2 {
		t.Errorf("signed in: %d people, want 2 (A, B)", got)
	}
	notSigned := signed
	notSigned.Not = true
	quiet := EventSegment{Conditions: []EventCondition{paid, notSigned}}
	// C, the paid user who did not sign in, is found, as a user with no
	// visit (TestPeopleNeverMoreThanVisitors).
	if got := size(t, ds, "people", quiet); got != 0 {
		t.Errorf("paid and not signed in: %d people, want 0", got)
	}
	// In scope visitors the plan follows the browser's events: b1, b2
	// and b3 have an event of A, who is paid.
	if got := size(t, ds, "visitors", EventSegment{Conditions: []EventCondition{paid}}); got != 3 {
		t.Errorf("visitors with plan paid: %d, want 3", got)
	}
	// Signed in at least 2 times: A (b1, b2, b3).
	if got := size(t, ds, "people", EventSegment{Conditions: []EventCondition{{Kind: "signed_in", N: 2}}}); got != 1 {
		t.Errorf("signed in twice: %d, want 1 (A)", got)
	}
}

// People in a range are the people with an event in it, as visitors
// are: a user of the store with no visit adds no person, so people are
// not more than visitors (only a shared browser can make them more,
// TestPeopleSharedBrowser). The users with no visit are counted
// apart, in NoVisit, for "paid, not signed in for 30 days".
// Omatienoo, 2026-12-14: 207 visitors and 290 people, of which 84 were
// store users with no visit.
func TestPeopleNeverMoreThanVisitors(t *testing.T) {
	ds := NewEventDataset(peopleEvents(), "", nil)
	users := map[string]string{"A": "paid", "B": "free", "C": "paid"}
	for i := 0; i < 20; i++ {
		users[fmt.Sprintf("idle%02d", i)] = "free"
	}
	ds.SetUsers(users)
	eval := func(scope string, seg EventSegment) *EventResult {
		t.Helper()
		r, err := ds.Evaluate(context.Background(), EventRequest{Start: "2026-12-01", End: "2026-12-02", Scope: scope, Next: true, Segments: []EventSegment{seg}})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	vis := eval("visitors", EventSegment{}).Total.Visitors
	all := eval("people", EventSegment{})
	if all.Total.Visitors > vis {
		t.Fatalf("people %d > visitors %d", all.Total.Visitors, vis)
	}
	// A, B, and the anonymous b3 and b4; C and the 20 idle users have
	// no visit.
	if all.Total.Visitors != 4 || all.Segments[0].Visitors != 4 {
		t.Errorf("people: total %d, segment %d, want 4", all.Total.Visitors, all.Segments[0].Visitors)
	}
	if all.Total.NoVisit != 21 {
		t.Errorf("no visit: %d, want 21 (C and 20 idle)", all.Total.NoVisit)
	}
	for _, c := range all.Segments[0].Next {
		if c.Visitors > all.Total.Visitors {
			t.Errorf("next %+v: %d people, more than the %d in the range", c.Condition, c.Visitors, all.Total.Visitors)
		}
	}
	for _, c := range all.Choices.Plans {
		if c.Value == "free" && c.Visitors != 1 {
			t.Errorf("choices.plans free: %d, want 1 (B)", c.Visitors)
		}
	}
	paid := EventCondition{Kind: "attr", Field: PlanField, Values: []string{"paid"}}
	notSigned := EventCondition{Kind: "signed_in", Not: true}
	quiet := eval("people", EventSegment{Conditions: []EventCondition{paid, notSigned}})
	if s := quiet.Segments[0]; s.Visitors != 0 || s.NoVisit != 1 {
		t.Errorf("paid and not signed in: %d people, %d with no visit, want 0 and 1 (C)", s.Visitors, s.NoVisit)
	}
	for _, st := range quiet.Segments[0].Steps {
		if st.Visitors > all.Total.Visitors || st.Alone > all.Total.Visitors {
			t.Errorf("step %+v: more than the %d people in the range", st, all.Total.Visitors)
		}
	}
}

// A browser shared by two users is one visitor and three people: each
// user, and its anonymous hits (ADR-041 point 2). So people can be more
// than visitors; the docs and the checks must not say "never".
func TestPeopleSharedBrowser(t *testing.T) {
	d := "2026-12-01"
	ds := NewEventDataset([]Event{
		{V: "b1", S: "s1", T: ts(d, 1), E: "auth", P: "/app", Pn: "A"},
		{V: "b1", S: "s2", T: ts(d, 2), E: "auth", P: "/app", Pn: "B"},
		{V: "b1", S: "s3", T: ts(d, 3), E: "pageview", P: "/"},
	}, "", nil)
	ds.SetUsers(map[string]string{"A": "free", "B": "free", "C": "paid"})
	if got := size(t, ds, "visitors", EventSegment{}); got != 1 {
		t.Errorf("visitors: %d, want 1", got)
	}
	r, err := ds.Evaluate(context.Background(), EventRequest{Start: d, End: d, Scope: "people", Segments: []EventSegment{{}}})
	if err != nil {
		t.Fatal(err)
	}
	if r.Total.Visitors != 3 || r.Total.NoVisit != 1 {
		t.Errorf("people: %d, no visit %d, want 3 (A, B, b1) and 1 (C)", r.Total.Visitors, r.Total.NoVisit)
	}
}

func TestPeopleChoicesAndNext(t *testing.T) {
	ds := peopleDataset()
	r, err := ds.Evaluate(context.Background(), EventRequest{Start: "2026-12-01", End: "2026-12-01", Scope: "people", Next: true,
		Segments: []EventSegment{{}}})
	if err != nil {
		t.Fatal(err)
	}
	plans := map[string]int{}
	for _, c := range r.Choices.Plans {
		plans[c.Value] = c.Visitors
	}
	if plans["paid"] != 1 || plans["free"] != 1 || len(plans) != 2 {
		t.Errorf("choices.plans: %v", r.Choices.Plans)
	}
	if r.Total.Visitors != 4 || r.Total.NoVisit != 1 {
		t.Errorf("total people: %d, no visit %d, want 4 and 1 (C)", r.Total.Visitors, r.Total.NoVisit)
	}
	var signed, plan, authEvent bool
	for _, c := range r.Segments[0].Next {
		if c.Condition == nil {
			continue
		}
		switch {
		case c.Condition.Kind == "signed_in":
			signed = c.Visitors == 2
		case c.Condition.Kind == "attr" && c.Condition.Field == PlanField && c.Condition.Values[0] == "paid":
			plan = c.Visitors == 1
		case c.Condition.Kind == "event" && c.Condition.Name == AuthEvent:
			authEvent = true
		}
	}
	if !signed || !plan || authEvent {
		t.Errorf("next: signed in (2) %v, plan paid (1) %v, auth as a plain event %v: %+v", signed, plan, authEvent, r.Segments[0].Next)
	}
}

func TestPeopleValidation(t *testing.T) {
	ok := EventRequest{Scope: "people", Segments: []EventSegment{{Conditions: []EventCondition{
		{Kind: "signed_in", Not: true}, {Kind: "attr", Field: "plan", Values: []string{"paid"}},
	}}}}
	if err := ValidateEventRequest(ok); err != nil {
		t.Errorf("valid request refused: %v", err)
	}
	if err := ValidateEventRequest(EventRequest{Scope: "persons"}); err == nil {
		t.Error("scope persons passed")
	}
	// No user store: the plan matches nobody, the people are the persons
	// of the events.
	ds := NewEventDataset(peopleEvents(), "", nil)
	if got := size(t, ds, "people", EventSegment{}); got != 4 {
		t.Errorf("people with no users: %d, want 4 (A, B, b3, b4)", got)
	}
	plain := NewEventDataset(exampleEvents(), "", nil)
	if plain.HasPeople() {
		t.Error("a dataset with no Pn and no users has people")
	}
}

func TestParseEventRowPerson(t *testing.T) {
	row := []string{"d", "v", "s", "1", "auth", "/", "", "", "", "", "fi", "p1"}
	e, _, ok := ParseEventRow(row)
	if !ok || e.Pn != "p1" || e.Person() != "p1" {
		t.Errorf("row with pn: %+v", e)
	}
	e, _, _ = ParseEventRow(row[:11])
	if e.Pn != "" || e.Person() != "v" {
		t.Errorf("row without pn: %+v", e)
	}
}
