package segments

import (
	"context"
	"fmt"
	"math/rand"
	"testing"
)

func pv(v, s string, t int64, p string) Event { return Event{V: v, S: s, T: t, E: "pageview", P: p} }
func ev(v, s string, t int64, name string) Event {
	return Event{V: v, S: s, T: t, E: name, P: "/"}
}

const h = int64(3600)

var (
	stepHome  = SeqStep{Kind: "pages", Pattern: "/"}
	stepCars  = SeqStep{Kind: "pages", Pattern: "/auto/*"}
	stepEmail = SeqStep{Kind: "event", Name: "email_click"}
)

func seq(window, scope string, steps ...SeqStep) EventCondition {
	return EventCondition{Kind: "sequence", Steps: steps, Window: window, Scope: scope}
}

func seqSize(t *testing.T, evs []Event, c EventCondition) int {
	t.Helper()
	ds := NewEventDataset(evs, "", nil)
	r, err := ds.Evaluate(context.Background(), EventRequest{Start: "2026-12-01", End: "2026-12-31", Segments: []EventSegment{{Conditions: []EventCondition{c}}}})
	if err != nil {
		t.Fatal(err)
	}
	return r.Segments[0].Visitors
}

func TestSequenceOrder(t *testing.T) {
	t0 := ts("2026-12-01", 0)
	cases := []struct {
		name string
		evs  []Event
		c    EventCondition
		want int
	}{
		{"in order", []Event{pv("v", "s", t0, "/"), pv("v", "s", t0+10, "/auto/1")}, seq("", "", stepHome, stepCars), 1},
		{"wrong order", []Event{pv("v", "s", t0, "/auto/1"), pv("v", "s", t0+10, "/")}, seq("", "", stepHome, stepCars), 0},
		{"wrong then right", []Event{pv("v", "s", t0, "/auto/1"), pv("v", "s", t0+10, "/"), pv("v", "s", t0+20, "/auto/2")}, seq("", "", stepHome, stepCars), 1},
		// One event is never two steps.
		{"same step twice, one event", []Event{pv("v", "s", t0, "/")}, seq("", "", stepHome, stepHome), 0},
		{"same step twice, two events", []Event{pv("v", "s", t0, "/"), pv("v", "s", t0+1, "/")}, seq("", "", stepHome, stepHome), 1},
		{"three steps", []Event{pv("v", "s", t0, "/"), pv("v", "s", t0+5, "/auto/1"), ev("v", "s", t0+9, "email_click")}, seq("", "", stepHome, stepCars, stepEmail), 1},
		{"three steps, last first", []Event{ev("v", "s", t0, "email_click"), pv("v", "s", t0+5, "/"), pv("v", "s", t0+9, "/auto/1")}, seq("", "", stepHome, stepCars, stepEmail), 0},
		// The window runs from step 1 to the last step.
		{"outside 1h", []Event{pv("v", "s", t0, "/"), pv("v", "s", t0+2*h, "/auto/1")}, seq("1h", "", stepHome, stepCars), 0},
		{"inside 1d", []Event{pv("v", "s", t0, "/"), pv("v", "s", t0+2*h, "/auto/1")}, seq("1d", "", stepHome, stepCars), 1},
		// The last step 1 before step 2 counts: the second home read is
		// 30 minutes before the car page.
		{"last step 1 counts", []Event{pv("v", "s", t0, "/"), pv("v", "s", t0+90*60, "/"), pv("v", "s", t0+2*h, "/auto/1")}, seq("1h", "", stepHome, stepCars), 1},
		{"window over three steps", []Event{pv("v", "s", t0, "/"), pv("v", "s", t0+50*60, "/auto/1"), ev("v", "s", t0+70*60, "email_click")}, seq("1h", "", stepHome, stepCars, stepEmail), 0},
		// Same session: both steps in one session.
		{"two sessions, any", []Event{pv("v", "s1", t0, "/"), pv("v", "s2", t0+h, "/auto/1")}, seq("", "", stepHome, stepCars), 1},
		{"two sessions, session scope", []Event{pv("v", "s1", t0, "/"), pv("v", "s2", t0+h, "/auto/1")}, seq("", "session", stepHome, stepCars), 0},
		{"one session, session scope", []Event{pv("v", "s1", t0, "/"), pv("v", "s2", t0+h, "/"), pv("v", "s2", t0+2*h, "/auto/1")}, seq("", "session", stepHome, stepCars), 1},
		// A property filter on an event step.
		{"prop", []Event{pv("v", "s", t0, "/"), {V: "v", S: "s", T: t0 + 1, E: "email_click", Props: map[string]string{"em": "a"}}},
			seq("", "", stepHome, SeqStep{Kind: "event", Name: "email_click", Prop: "em", Values: []string{"b"}}), 0},
	}
	for _, c := range cases {
		if got := seqSize(t, c.evs, c.c); got != c.want {
			t.Errorf("%s: %d, want %d", c.name, got, c.want)
		}
	}
}

// bruteReached tries every choice of events: the most steps reached in
// order (strictly later events), within the window of the first step.
func bruteReached(ds *EventDataset, evs []int, steps []SeqStep, win int64) int {
	best := 0
	var walk func(k, from int, start int64)
	walk = func(k, from int, start int64) {
		if k > best {
			best = k
		}
		if k == len(steps) {
			return
		}
		for j := from; j < len(evs); j++ {
			e := &ds.events[evs[j]]
			if !ds.stepMatches(e, &steps[k]) {
				continue
			}
			st := start
			if k == 0 {
				st = e.T
			}
			if win > 0 && e.T-st > win {
				continue
			}
			walk(k+1, j+1, st)
		}
	}
	walk(0, 0, 0)
	return best
}

// The one-pass evaluation against trying every choice, on random visits.
func TestSequenceAgainstBruteForce(t *testing.T) {
	rng := rand.New(rand.NewSource(38))
	pages := []string{"/", "/auto/1", "/auto/2", "/hinta"}
	names := []string{"email_click", "url_interest"}
	steps := [][]SeqStep{
		{stepHome, stepCars},
		{stepCars, stepEmail},
		{stepHome, stepCars, stepEmail},
		{stepCars, stepCars, stepEmail},
		{stepEmail, stepHome, stepEmail},
	}
	wins := []int64{0, h, 86400}
	t0 := ts("2026-12-01", 0)
	for trial := range 400 {
		var evs []Event
		n := 1 + rng.Intn(9)
		tt := t0
		for range n {
			tt += int64(rng.Intn(int(2 * h)))
			if rng.Intn(3) == 0 {
				evs = append(evs, ev("v", "s", tt, names[rng.Intn(len(names))]))
			} else {
				evs = append(evs, pv("v", "s", tt, pages[rng.Intn(len(pages))]))
			}
		}
		ds := NewEventDataset(evs, "", nil)
		idx := make([]int, len(ds.events))
		for i := range idx {
			idx[i] = i
		}
		for _, st := range steps {
			for _, w := range wins {
				got := ds.seqReached(idx, st, w, false)
				want := bruteReached(ds, idx, st, w)
				if got != want {
					t.Fatalf("trial %d, steps %v, window %d: reached %d, brute force %d; events %v", trial, st, w, got, want, evs)
				}
			}
		}
	}
}

// The narrowing column: one row per condition, a sequence one per step;
// each row's size after the rows before it, and alone.
func TestSegmentSteps(t *testing.T) {
	t0 := ts("2026-12-01", 0)
	evs := []Event{
		// a: home, cars, email in order.
		pv("a", "a1", t0, "/"), pv("a", "a1", t0+10, "/auto/1"), ev("a", "a1", t0+20, "email_click"),
		// b: home, cars; then email in a later session.
		pv("b", "b1", t0, "/"), pv("b", "b1", t0+10, "/auto/1"), ev("b", "b2", t0+3*86400, "email_click"),
		// c: cars before home, no email.
		pv("c", "c1", t0, "/auto/1"), pv("c", "c1", t0+10, "/"),
		// d: home only.
		pv("d", "d1", t0, "/"),
	}
	ds := NewEventDataset(evs, "", nil)
	r, err := ds.Evaluate(context.Background(), EventRequest{Start: "2026-12-01", End: "2026-12-31", Segments: []EventSegment{
		{Conditions: []EventCondition{seq("1d", "", stepHome, stepCars, stepEmail)}},
		{Conditions: []EventCondition{{Kind: "pages", Pattern: "/"}, {Kind: "pages", Pattern: "/auto/*"}, {Kind: "event", Name: "email_click"}}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	ordered, plain := r.Segments[0].Steps, r.Segments[1].Steps
	wantOrdered := []EventStep{{Visitors: 4, Alone: 4}, {Visitors: 2, Alone: 3}, {Visitors: 1, Alone: 2}}
	wantPlain := []EventStep{{Visitors: 4, Alone: 4}, {Visitors: 3, Alone: 3}, {Visitors: 2, Alone: 2}}
	if fmt.Sprint(ordered) != fmt.Sprint(wantOrdered) {
		t.Errorf("ordered steps %v, want %v", ordered, wantOrdered)
	}
	if fmt.Sprint(plain) != fmt.Sprint(wantPlain) {
		t.Errorf("plain steps %v, want %v", plain, wantPlain)
	}
	if r.Segments[0].Visitors != 1 || r.Segments[1].Visitors != 2 {
		t.Errorf("sizes %d and %d, want 1 and 2", r.Segments[0].Visitors, r.Segments[1].Visitors)
	}
}

// Next: each candidate's size is the size of the segment with it added.
func TestNextCandidates(t *testing.T) {
	t0 := ts("2026-12-01", 0)
	evs := []Event{
		pv("a", "a1", t0, "/"), pv("a", "a1", t0+10, "/auto/1"), ev("a", "a1", t0+20, "email_click"),
		pv("b", "b1", t0, "/"), pv("b", "b1", t0+10, "/auto/1"), ev("b", "b2", t0+3*86400, "email_click"),
		pv("c", "c1", t0, "/auto/1"), pv("c", "c1", t0+10, "/"),
		pv("d", "d1", t0, "/"),
	}
	ds := NewEventDataset(evs, "", nil)
	ask := func(seg EventSegment) []EventCandidate {
		r, err := ds.Evaluate(context.Background(), EventRequest{Start: "2026-12-01", End: "2026-12-31", Next: true, Segments: []EventSegment{seg}})
		if err != nil {
			t.Fatal(err)
		}
		if r.Segments[0].Next == nil {
			t.Fatal("no candidates")
		}
		return r.Segments[0].Next
	}
	sizeWith := func(seg EventSegment) int {
		r, err := ds.Evaluate(context.Background(), EventRequest{Start: "2026-12-01", End: "2026-12-31", Segments: []EventSegment{seg}})
		if err != nil {
			t.Fatal(err)
		}
		return r.Segments[0].Visitors
	}
	// Plain: read a home page; the candidates are conditions.
	plain := EventSegment{Conditions: []EventCondition{{Kind: "pages", Pattern: "/"}}}
	got := ask(plain)
	for i, c := range got {
		if c.Condition == nil || c.Step != nil {
			t.Fatalf("plain candidate %d is not a condition: %+v", i, c)
		}
		if i > 0 && got[i-1].Visitors < c.Visitors {
			t.Errorf("not largest first: %+v", got)
		}
		trial := plain
		trial.Conditions = append([]EventCondition{}, plain.Conditions...)
		trial.Conditions = append(trial.Conditions, *c.Condition)
		if want := sizeWith(trial); c.Visitors != want {
			t.Errorf("candidate %s: %d, segment with it %d", condKey(*c.Condition), c.Visitors, want)
		}
		if condKey(*c.Condition) == condKey(plain.Conditions[0]) {
			t.Errorf("the segment's own condition is offered again")
		}
	}
	// Ordered, within 1 day: home then cars; the candidates are steps.
	ord := EventSegment{Conditions: []EventCondition{seq("1d", "", stepHome, stepCars)}}
	got = ask(ord)
	found := false
	for _, c := range got {
		if c.Step == nil {
			t.Fatalf("ordered candidate is not a step: %+v", c)
		}
		trial := EventSegment{Conditions: []EventCondition{seq("1d", "", stepHome, stepCars, *c.Step)}}
		if want := sizeWith(trial); c.Visitors != want {
			t.Errorf("step %s: %d, segment with it %d", stepKey(*c.Step), c.Visitors, want)
		}
		if c.Step.Kind == "event" && c.Step.Name == "email_click" {
			found = true
			// b's email is 3 days later: only a.
			if c.Visitors != 1 {
				t.Errorf("email_click as step 3 within 1 day: %d, want 1", c.Visitors)
			}
		}
	}
	if !found {
		t.Errorf("email_click is not offered as a step: %+v", got)
	}
}

func TestSequenceValidation(t *testing.T) {
	bad := []EventCondition{
		seq("", "", stepHome),
		seq("", "", stepHome, stepCars, stepEmail, stepHome),
		seq("2h", "", stepHome, stepCars),
		seq("", "visitors", stepHome, stepCars),
		seq("", "", stepHome, SeqStep{Kind: "event"}),
		seq("", "", stepHome, SeqStep{Kind: "attr"}),
		seq("", "", stepHome, SeqStep{Kind: "pages", Pattern: "auto"}),
		seq("", "", stepHome, SeqStep{Kind: "event", Name: "x", Prop: "em"}),
		{Kind: "sequence", Steps: []SeqStep{stepHome, stepCars}, Name: "x"},
	}
	for i, c := range bad {
		if err := ValidateEventRequest(EventRequest{Segments: []EventSegment{{Conditions: []EventCondition{c}}}}); err == nil {
			t.Errorf("case %d accepted: %+v", i, c)
		}
	}
	good := seq("7d", "session", stepHome, stepCars, SeqStep{Kind: "event", Name: "email_click", Prop: "em", Values: []string{"a"}})
	if err := ValidateEventRequest(EventRequest{Segments: []EventSegment{{Conditions: []EventCondition{good}}}}); err != nil {
		t.Errorf("good sequence refused: %v", err)
	}
}
