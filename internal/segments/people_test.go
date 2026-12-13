package segments

import (
	"context"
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
	// Visitors: four browsers. People: A, B, C, the anonymous b3 and b4.
	if got := size(t, ds, "visitors", all); got != 4 {
		t.Errorf("visitors: %d, want 4", got)
	}
	if got := size(t, ds, "people", all); got != 5 {
		t.Errorf("people: %d, want 5 (A, B, C, b3, b4)", got)
	}
	paid := EventCondition{Kind: "attr", Field: PlanField, Values: []string{"paid"}}
	if got := size(t, ds, "people", EventSegment{Conditions: []EventCondition{paid}}); got != 2 {
		t.Errorf("plan is paid: %d people, want 2 (A, C)", got)
	}
	signed := EventCondition{Kind: "signed_in"}
	if got := size(t, ds, "people", EventSegment{Conditions: []EventCondition{signed}}); got != 2 {
		t.Errorf("signed in: %d people, want 2 (A, B)", got)
	}
	notSigned := signed
	notSigned.Not = true
	quiet := EventSegment{Conditions: []EventCondition{paid, notSigned}}
	if got := size(t, ds, "people", quiet); got != 1 {
		t.Errorf("paid and not signed in: %d, want 1 (C)", got)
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
	if plans["paid"] != 2 || plans["free"] != 1 || len(plans) != 2 {
		t.Errorf("choices.plans: %v", r.Choices.Plans)
	}
	if r.Total.Visitors != 5 {
		t.Errorf("total people: %d, want 5", r.Total.Visitors)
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
			plan = c.Visitors == 2
		case c.Condition.Kind == "event" && c.Condition.Name == AuthEvent:
			authEvent = true
		}
	}
	if !signed || !plan || authEvent {
		t.Errorf("next: signed in (2) %v, plan paid (2) %v, auth as a plain event %v: %+v", signed, plan, authEvent, r.Segments[0].Next)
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
