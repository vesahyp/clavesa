package segments

import (
	"context"
	"testing"
	"time"
)

func ts(day string, h int) int64 {
	t, _ := time.Parse("2006-01-02", day)
	return t.Add(time.Duration(h) * time.Hour).Unix()
}

// The ADR-038 example on a tiny site: v1 came from Google, read 3 car
// pages and clicked an alert email; v2 came from Google and read 3 car
// pages; v3 came direct and clicked the email; v4 is a desktop visitor.
func exampleEvents() []Event {
	d := "2026-12-01"
	return []Event{
		{V: "v1", S: "s1", T: ts(d, 1), E: "pageview", P: "/", Host: "www.google.com", Device: "mobile", Country: "FI"},
		{V: "v1", S: "s1", T: ts(d, 2), E: "pageview", P: "/auto/1?x=1", Device: "mobile", Country: "FI"},
		{V: "v1", S: "s1", T: ts(d, 3), E: "pageview", P: "/auto/2", Device: "mobile", Country: "FI"},
		{V: "v1", S: "s1", T: ts(d, 4), E: "pageview", P: "/auto/3", Device: "mobile", Country: "FI"},
		{V: "v1", S: "s9", T: ts("2026-12-02", 1), E: "email_click", P: "/auto/3", Props: map[string]string{"em": "price-drop"}, Device: "mobile", Country: "FI"},
		{V: "v2", S: "s2", T: ts(d, 1), E: "pageview", P: "/auto/7", Host: "google.fi", Device: "mobile", Country: "SE"},
		{V: "v2", S: "s2", T: ts(d, 2), E: "pageview", P: "/auto/8", Device: "mobile", Country: "SE"},
		{V: "v2", S: "s2", T: ts(d, 3), E: "pageview", P: "/auto/9", Device: "mobile", Country: "SE"},
		{V: "v3", S: "s3", T: ts(d, 1), E: "pageview", P: "/", Device: "mobile", Country: "FI"},
		{V: "v3", S: "s3", T: ts(d, 2), E: "email_click", P: "/", Props: map[string]string{"em": "new-match"}, Device: "mobile", Country: "FI"},
		{V: "v4", S: "s4", T: ts(d, 1), E: "pageview", P: "/", Host: "ecarbrowser.fi", Device: "desktop", Country: "FI"},
	}
}

func size(t *testing.T, ds *EventDataset, scope string, seg EventSegment) int {
	t.Helper()
	r, err := ds.Evaluate(context.Background(), EventRequest{Start: "2026-12-01", End: "2026-12-02", Scope: scope, Segments: []EventSegment{seg}})
	if err != nil {
		t.Fatal(err)
	}
	if scope == "sessions" {
		return r.Segments[0].Sessions
	}
	return r.Segments[0].Visitors
}

func TestEventExample(t *testing.T) {
	ds := NewEventDataset(exampleEvents(), "ecarbrowser.fi", nil)
	google := EventCondition{Kind: "came_from", Values: []string{"Google"}}
	cars := EventCondition{Kind: "pages", N: 3, Pattern: "/auto/*"}
	email := EventCondition{Kind: "event", Name: "email_click", N: 1}
	cases := []struct {
		name string
		seg  EventSegment
		want int
	}{
		{"all", EventSegment{}, 4},
		{"google", EventSegment{Conditions: []EventCondition{google}}, 2},
		{"google+cars", EventSegment{Conditions: []EventCondition{google, cars}}, 2},
		{"example", EventSegment{Conditions: []EventCondition{google, cars, email}}, 1},
		{"google or email", EventSegment{Match: "any", Conditions: []EventCondition{google, email}}, 3},
		{"not email", EventSegment{Conditions: []EventCondition{{Kind: "event", Name: "email_click", Not: true}}}, 2},
		{"email prop", EventSegment{Conditions: []EventCondition{{Kind: "event", Name: "email_click", Prop: "em", Values: []string{"new-match"}}}}, 1},
		{"desktop", EventSegment{Conditions: []EventCondition{{Kind: "attr", Field: "device", Values: []string{"desktop"}}}}, 1},
		{"SE", EventSegment{Conditions: []EventCondition{{Kind: "attr", Field: "country", Values: []string{"SE"}}}}, 1},
		// The site itself as a referrer is no source: v4 is Direct. v1's
		// later direct session does not count: a visitor's source is
		// that of its first session.
		{"direct", EventSegment{Conditions: []EventCondition{{Kind: "came_from", Values: []string{"Direct"}}}}, 2},
	}
	for _, c := range cases {
		if got := size(t, ds, "visitors", c.seg); got != c.want {
			t.Errorf("%s: %d visitors, want %d", c.name, got, c.want)
		}
	}
	// Per session the example matches nobody: the email came in another session.
	if got := size(t, ds, "sessions", EventSegment{Conditions: []EventCondition{google, cars, email}}); got != 0 {
		t.Errorf("example per session: %d, want 0", got)
	}
}

func TestEventChoices(t *testing.T) {
	ds := NewEventDataset(exampleEvents(), "ecarbrowser.fi", nil)
	r, err := ds.Evaluate(context.Background(), EventRequest{Start: "2026-12-01", End: "2026-12-02"})
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Choices.Pages) != 2 || r.Choices.Pages[0].Value != "/" || r.Choices.Pages[1].Value != "/auto/*" || r.Choices.Pages[1].Visitors != 2 {
		t.Errorf("page patterns %+v", r.Choices.Pages)
	}
	if len(r.Choices.Events) != 1 || r.Choices.Events[0].Value != "email_click" || len(r.Choices.Events[0].Props["em"]) != 2 {
		t.Errorf("events %+v", r.Choices.Events)
	}
	if r.Total.Visitors != 4 || len(r.Total.Daily) != 2 {
		t.Errorf("total %+v", r.Total)
	}
}

func TestEventValidate(t *testing.T) {
	bad := []EventCondition{
		{Kind: "sql", Values: []string{"x"}},
		{Kind: "came_from"},
		{Kind: "pages", Pattern: "auto"},
		{Kind: "event"},
		{Kind: "attr", Field: "ua", Values: []string{"x"}},
		{Kind: "pages", N: 5000},
		{Kind: "event", Name: "x", Values: []string{"y"}},
	}
	for _, c := range bad {
		if err := ValidateEventRequest(EventRequest{Segments: []EventSegment{{Conditions: []EventCondition{c}}}}); err == nil {
			t.Errorf("%+v: no error", c)
		}
	}
	seven := make([]EventCondition, 7)
	for i := range seven {
		seven[i] = EventCondition{Kind: "pages"}
	}
	if err := ValidateEventRequest(EventRequest{Segments: []EventSegment{{Conditions: seven}, {Conditions: seven}}}); err == nil {
		t.Error("14 conditions in A and B: no error")
	}
	if err := ValidateEventRequest(EventRequest{Days: 401}); err == nil {
		t.Error("days 401: no error")
	}
	ds := NewEventDataset(exampleEvents(), "ecarbrowser.fi", nil)
	if r, err := ds.Evaluate(context.Background(), EventRequest{Days: 1}); err != nil || r.Range.Start != "2026-12-02" || r.Range.End != "2026-12-02" {
		t.Errorf("days 1: %+v %v", r.Range, err)
	}
	if err := ValidateEventRequest(EventRequest{Scope: "rows"}); err == nil {
		t.Error("scope rows: no error")
	}
}

func TestSessionStartCountsAsPageWithoutPageviews(t *testing.T) {
	evs := []Event{
		{V: "a", S: "1", T: ts("2026-12-01", 1), E: "session_start", P: "/x"},
		{V: "a", S: "2", T: ts("2026-12-01", 2), E: "session_start", P: "/y"},
	}
	ds := NewEventDataset(evs, "site", nil)
	if got := size(t, ds, "visitors", EventSegment{Conditions: []EventCondition{{Kind: "pages", N: 2}}}); got != 1 {
		t.Errorf("got %d, want 1", got)
	}
}

// A site that moved from session_start to pageview events: before the
// move each session_start is a page read, after it only pageviews are.
func TestPageReadsAcrossTrackerMove(t *testing.T) {
	evs := []Event{
		{V: "a", S: "1", T: ts("2026-12-01", 1), E: "session_start", P: "/x"},
		{V: "a", S: "2", T: ts("2026-12-01", 2), E: "session_start", P: "/y"},
		{V: "a", S: "3", T: ts("2026-12-01", 3), E: "session_start", P: "/z"},
		{V: "a", S: "3", T: ts("2026-12-01", 3), E: "pageview", P: "/z"},
	}
	ds := NewEventDataset(evs, "site", nil)
	if got := size(t, ds, "visitors", EventSegment{Conditions: []EventCondition{{Kind: "pages", N: 3}}}); got != 1 {
		t.Errorf("3 page reads: got %d, want 1", got)
	}
	if got := size(t, ds, "visitors", EventSegment{Conditions: []EventCondition{{Kind: "pages", N: 4}}}); got != 0 {
		t.Errorf("4 page reads: got %d, want 0 (session 3 counts once)", got)
	}
}

// Days are counted in the workspace's zone: 23:30 UTC on 30 November is
// 1 December in Helsinki.
func TestEventDaysInZone(t *testing.T) {
	hel, err := time.LoadLocation("Europe/Helsinki")
	if err != nil {
		t.Skip(err)
	}
	evs := []Event{{V: "a", S: "1", T: ts("2026-11-30", 23) + 1800, E: "pageview", P: "/"}}
	if ds := NewEventDataset(evs, "site", hel); ds.max != "2026-12-01" {
		t.Errorf("Helsinki day %s, want 2026-12-01", ds.max)
	}
	if ds := NewEventDataset(evs, "site", nil); ds.max != "2026-11-30" {
		t.Errorf("UTC day %s, want 2026-11-30", ds.max)
	}
}

// New and returning per day, and a segment's breakdown (task 3 of the
// Segments page): v1 is new on 12-01 and returning on 12-02; the
// breakdown counts visitors per landing page, source and event.
func TestEventNewAndTop(t *testing.T) {
	ds := NewEventDataset(exampleEvents(), "ecarbrowser.fi", nil)
	r, err := ds.Evaluate(context.Background(), EventRequest{Start: "2026-12-01", End: "2026-12-02", Segments: []EventSegment{{Match: "all"}}})
	if err != nil {
		t.Fatal(err)
	}
	d := r.Total.Daily
	if d[0].Visitors != 4 || d[0].New != 4 || d[1].Visitors != 1 || d[1].New != 0 {
		t.Fatalf("daily = %+v", d)
	}
	// From 12-02 only, v1 is first seen that day: new.
	r2, _ := ds.Evaluate(context.Background(), EventRequest{Start: "2026-12-02", End: "2026-12-02"})
	if r2.Total.Daily[0].New != 1 {
		t.Fatalf("one-day range: %+v", r2.Total.Daily)
	}
	top := r.Segments[0].Top
	if top == nil || r.Total.Top != nil {
		t.Fatalf("top on the segment only: %+v / %+v", top, r.Total.Top)
	}
	want := func(name string, got []EventChoice, value string, n int) {
		for _, c := range got {
			if c.Value == value {
				if c.Visitors != n {
					t.Errorf("%s %s: %d visitors, want %d", name, value, c.Visitors, n)
				}
				return
			}
		}
		t.Errorf("%s: no %s in %+v", name, value, got)
	}
	want("landing", top.Landing, "/", 3)       // v1, v3, v4
	want("landing", top.Landing, "/auto/*", 1) // v2
	want("sources", top.Sources, "Google", 2)
	want("sources", top.Sources, "Direct", 3) // v3, v4, and v1's second session
	want("events", top.Events, "email_click", 2)
	if len(top.Events) != 1 {
		t.Errorf("page reads in the events: %+v", top.Events)
	}
}

// Within: the conditions hold in one session, or in a window after the
// visitor's first event. v1 read 3 car pages in s1 and clicked the email
// in s9 exactly one day after its first event; v3 read a page and
// clicked the email in s3.
func TestEventWithin(t *testing.T) {
	ds := NewEventDataset(exampleEvents(), "ecarbrowser.fi", nil)
	google := EventCondition{Kind: "came_from", Values: []string{"Google"}}
	cars := EventCondition{Kind: "pages", N: 3, Pattern: "/auto/*"}
	page := EventCondition{Kind: "pages", N: 1}
	email := EventCondition{Kind: "event", Name: "email_click", N: 1}
	cases := []struct {
		name   string
		within string
		conds  []EventCondition
		want   int
	}{
		{"cars+email any time", "", []EventCondition{cars, email}, 1},
		{"cars+email same session", "session", []EventCondition{cars, email}, 0},
		{"cars+email 7 days", "7d", []EventCondition{cars, email}, 1},
		// The window ends before the first event plus one day.
		{"cars+email 1 day", "1d", []EventCondition{cars, email}, 0},
		{"page+email any time", "", []EventCondition{page, email}, 2},
		{"page+email same session", "session", []EventCondition{page, email}, 1},
		// In a session the source is that session's: v1's s9 is direct.
		{"google+email any time", "", []EventCondition{google, email}, 1},
		{"google+email same session", "session", []EventCondition{google, email}, 0},
		{"cars 1 day", "1d", []EventCondition{cars}, 2},
		{"no conditions", "session", nil, 4},
	}
	for _, c := range cases {
		seg := EventSegment{Within: c.within, Conditions: c.conds}
		if got := size(t, ds, "visitors", seg); got != c.want {
			t.Errorf("%s: %d visitors, want %d", c.name, got, c.want)
		}
	}
	// The size counts the visitor's whole activity: v3's sessions.
	r, err := ds.Evaluate(context.Background(), EventRequest{Start: "2026-12-01", End: "2026-12-02", Segments: []EventSegment{{Within: "session", Conditions: []EventCondition{page, email}}}})
	if err != nil {
		t.Fatal(err)
	}
	if r.Segments[0].Sessions != 1 {
		t.Errorf("sessions: %d, want 1", r.Segments[0].Sessions)
	}
	if err := ValidateEventRequest(EventRequest{Segments: []EventSegment{{Within: "2d"}}}); err == nil {
		t.Error("within 2d: no error")
	}
}

// The browser language is a built-in visitor property (ADR-040): a
// condition, a choice, a next candidate and a row of the breakdown.
func TestEventLanguage(t *testing.T) {
	evs := exampleEvents()
	for i := range evs {
		switch evs[i].V {
		case "v1", "v3":
			evs[i].Lang = "fi-FI"
		case "v2":
			evs[i].Lang = "sv-SE"
		}
	}
	ds := NewEventDataset(evs, "ecarbrowser.fi", nil)
	fi := EventCondition{Kind: "attr", Field: "language", Values: []string{"fi-FI"}}
	if n := size(t, ds, "visitors", EventSegment{Conditions: []EventCondition{fi}}); n != 2 {
		t.Errorf("fi-FI visitors = %d, want 2", n)
	}
	r, err := ds.Evaluate(context.Background(), EventRequest{Start: "2026-12-01", End: "2026-12-02", Next: true, Segments: []EventSegment{{}}})
	if err != nil {
		t.Fatal(err)
	}
	if got := r.Choices.Languages; len(got) != 2 || got[0] != (EventChoice{"fi-FI", 2}) || got[1] != (EventChoice{"sv-SE", 1}) {
		t.Errorf("choices = %v", got)
	}
	if top := r.Segments[0].Top; top == nil || len(top.Languages) != 2 || top.Languages[0].Value != "fi-FI" {
		t.Errorf("breakdown = %+v", top)
	}
	found := false
	for _, c := range r.Segments[0].Next {
		if c.Condition != nil && c.Condition.Kind == "attr" && c.Condition.Field == "language" {
			found = true
		}
	}
	if !found {
		t.Error("no language among the next conditions")
	}
	bad := EventRequest{Segments: []EventSegment{{Conditions: []EventCondition{{Kind: "attr", Field: "browser", Values: []string{"x"}}}}}}
	if ValidateEventRequest(bad) == nil {
		t.Error("attr field browser passed")
	}
}
