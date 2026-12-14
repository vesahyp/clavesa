package segments

// Sequences, the narrowing steps and the next condition (ADR-038 slice 4).
//
// A sequence leaf holds 2 or 3 steps, each a page read (a pattern) or an
// event (a name, optionally a property value). It is true for a visitor
// whose events contain the steps in that order, each step strictly after
// the one before, and, with a window, the last step at most that long
// after the first. With scope "session" all steps are in one session.
//
// The steps of a segment are its sizes after each condition in turn, and
// each condition alone: the narrowing column of the Segments page. A
// sequence gives one row per step, so with its steps last the column is a
// funnel. Next ranks the conditions that could be added by the size each
// leaves, so the page shows the count before the tap.

import (
	"context"
	"fmt"
	"sort"
	"strconv"
)

// MaxSeqSteps is the most steps a sequence has.
const MaxSeqSteps = 3

// SeqWindows are the windows a sequence can take.
var SeqWindows = []string{"1h", "1d", "7d", "30d"}

// SeqStep is one step of a sequence: a page read on Pattern ("" is any
// page), or the event Name, with Prop one of Values when Prop is set.
type SeqStep struct {
	Kind    string       `json:"kind"` // pages or event
	Pattern string       `json:"pattern,omitempty"`
	Name    string       `json:"name,omitempty"`
	Prop    string       `json:"prop,omitempty"`
	Values  []string     `json:"values,omitempty"`
	Props   []PropFilter `json:"props,omitempty"`
	// Split: a property key whose values split this step's row (C).
	Split string `json:"split,omitempty"`
}

// EventStep is one row of the narrowing column: the size after this
// condition (and all before it), and the size of this condition alone.
type EventStep struct {
	Visitors int `json:"visitors"`
	Alone    int `json:"alone"`
	// Split: the row per value of the step's split key, when it has one.
	Split []EventSplit `json:"split,omitempty"`
}

// EventCandidate is a condition that could be added to a segment, with
// the visitors the segment would have with it. In an ordered segment
// (its last condition a sequence of fewer than MaxSeqSteps steps) it is
// a Step that would be added to the sequence.
type EventCandidate struct {
	Condition *EventCondition `json:"condition,omitempty"`
	Step      *SeqStep        `json:"step,omitempty"`
	Visitors  int             `json:"visitors"`
}

// exactCandidates is how many of the most common candidates are counted;
// maxCandidates how many the answer carries.
const (
	maxCandidates   = 30
	exactCandidates = 40
)

func windowSeconds(w string) int64 {
	if w == "1h" {
		return 3600
	}
	return withinSeconds(w)
}

func (c EventCondition) validateSequence() error {
	if len(c.Steps) < 2 || len(c.Steps) > MaxSeqSteps {
		return fmt.Errorf("a sequence has 2 or %d steps", MaxSeqSteps)
	}
	if c.Window != "" && !contains(SeqWindows, c.Window) {
		return fmt.Errorf("window %q: use 1h, 1d, 7d or 30d", c.Window)
	}
	if c.Scope != "" && c.Scope != "session" {
		return fmt.Errorf("sequence scope %q: leave it out or use session", c.Scope)
	}
	if c.N != 0 || c.Name != "" || c.Pattern != "" || c.Prop != "" || len(c.Values) > 0 || len(c.Props) > 0 {
		return fmt.Errorf("a sequence takes its values in its steps")
	}
	for i, st := range c.Steps {
		if err := st.validate(); err != nil {
			return fmt.Errorf("step %d: %w", i+1, err)
		}
	}
	return nil
}

func (st SeqStep) validate() error {
	if len(st.Values) > MaxValues {
		return fmt.Errorf("at most %d values", MaxValues)
	}
	for _, v := range append(append([]string{}, st.Values...), st.Pattern, st.Name, st.Prop) {
		if len(v) > MaxValueLen {
			return fmt.Errorf("a value is longer than %d characters", MaxValueLen)
		}
	}
	switch st.Kind {
	case "pages":
		if st.Pattern != "" && st.Pattern[0] != '/' {
			return fmt.Errorf("pattern %q must start with /", st.Pattern)
		}
		if st.Name != "" || st.Prop != "" || len(st.Values) > 0 || len(st.Props) > 0 {
			return fmt.Errorf("a page step takes only a pattern")
		}
	case "event":
		if st.Name == "" {
			return fmt.Errorf("an event step needs a name")
		}
		if st.Pattern != "" {
			return fmt.Errorf("an event step takes no pattern")
		}
		if (st.Prop != "") != (len(st.Values) > 0) {
			return fmt.Errorf("a property filter needs both prop and a value")
		}
		if err := validateProps(st.Prop, st.Values, st.Props); err != nil {
			return err
		}
	default:
		return fmt.Errorf("step kind %q: use pages or event", st.Kind)
	}
	return nil
}

func (ds *EventDataset) stepMatches(e *Event, st *SeqStep) bool {
	if st.Kind == "pages" {
		return ds.isPage(e) && PathMatches(st.Pattern, e.P)
	}
	if e.E != st.Name {
		return false
	}
	return propsPass(filtersOf(st.Prop, st.Values, st.Props), e.Props)
}

// seqReached is how many steps of the sequence the events (indexes, in
// time order) reach in order: len(steps) when the whole sequence holds.
// With a window, the steps reached must lie within it of their first.
//
// One pass: best[k] is the latest time step 1 can have in a chain of
// steps 1..k+1 so far, so for each event of step k+1 the chain with the
// shortest span ends there. Steps are tried last to first, so one event
// never serves two steps of one chain.
func (ds *EventDataset) seqReached(evs []int, steps []SeqStep, win int64, perSession bool) int {
	if perSession {
		bySess := map[string][]int{}
		var order []string
		for _, i := range evs {
			s := ds.events[i].S
			if _, ok := bySess[s]; !ok {
				order = append(order, s)
			}
			bySess[s] = append(bySess[s], i)
		}
		most := 0
		for _, s := range order {
			if r := ds.seqReached(bySess[s], steps, win, false); r > most {
				most = r
			}
		}
		return most
	}
	m := len(steps)
	best := make([]int64, m)
	set := make([]bool, m)
	reached := 0
	for _, i := range evs {
		e := &ds.events[i]
		for k := m - 1; k >= 0; k-- {
			if !ds.stepMatches(e, &steps[k]) {
				continue
			}
			start := e.T
			if k > 0 {
				if !set[k-1] {
					continue
				}
				start = best[k-1]
			}
			if win > 0 && e.T-start > win {
				continue
			}
			if !set[k] || start > best[k] {
				best[k], set[k] = start, true
			}
			if k+1 > reached {
				reached = k + 1
			}
		}
		if reached == m && win == 0 {
			break
		}
	}
	return reached
}

// rowConditions are the conditions of the narrowing column, one per row:
// a sequence of m steps becomes m rows, the sequence of its first k steps
// (k = 1..m), and alone the k-th step as a one-step sequence.
func rowConditions(conds []EventCondition) (prefix [][]EventCondition, alone []EventCondition) {
	for i, c := range conds {
		if c.Kind != "sequence" {
			prefix = append(prefix, conds[:i+1])
			alone = append(alone, c)
			continue
		}
		for k := 1; k <= len(c.Steps); k++ {
			part := c
			part.Steps = c.Steps[:k]
			p := append(append([]EventCondition{}, conds[:i]...), part)
			prefix = append(prefix, p)
			one := c
			one.Steps = c.Steps[k-1 : k]
			alone = append(alone, one)
		}
	}
	return prefix, alone
}

// countVisitors counts the visitors (people) of us, leaving out a user
// with no visit in the range.
func countVisitors(us []*unit) int {
	vis := map[string]bool{}
	for _, u := range us {
		if u.noVisit() {
			continue
		}
		vis[u.visitor] = true
	}
	return len(vis)
}

// steps is the narrowing column of seg over the units.
func (ds *EventDataset) steps(ctx context.Context, units []*unit, seg EventSegment, sessSource map[string]string) []EventStep {
	if len(seg.Conditions) == 0 {
		return nil
	}
	prefix, alone := rowConditions(seg.Conditions)
	out := make([]EventStep, len(prefix))
	rowIn := make([][]*unit, len(prefix))
	for r := range prefix {
		var in, one []*unit
		p := seg
		p.Conditions = prefix[r]
		a := seg
		a.Conditions = []EventCondition{alone[r]}
		for _, u := range units {
			if ctx.Err() != nil {
				return out
			}
			if ds.matchesWithin(u, p, sessSource) {
				in = append(in, u)
			}
			if ds.matchesWithin(u, a, sessSource) {
				one = append(one, u)
			}
		}
		out[r] = EventStep{Visitors: countVisitors(in), Alone: countVisitors(one)}
		rowIn[r] = in
	}
	ds.split(ctx, units, seg, sessSource, out, rowIn)
	return out
}

// condKey names a condition for comparing candidates with the segment's
// own conditions.
func condKey(c EventCondition) string {
	switch c.Kind {
	case "signed_in":
		return "signed_in\x00" + strconv.Itoa(atLeast(c.N))
	case "came_from", "attr":
		v := ""
		if len(c.Values) == 1 {
			v = c.Values[0]
		}
		return c.Kind + "\x00" + c.Field + "\x00" + v
	case "pages":
		return "pages\x00" + c.Pattern + "\x00" + strconv.Itoa(atLeast(c.N))
	case "event":
		v := ""
		if len(c.Values) == 1 {
			v = c.Values[0]
		}
		return "event\x00" + c.Name + "\x00" + c.Prop + "\x00" + v + "\x00" + strconv.Itoa(atLeast(c.N)) + "\x00" + propsKey(c.Props)
	}
	return ""
}

func stepKey(st SeqStep) string {
	if st.Kind == "pages" {
		return condKey(EventCondition{Kind: "pages", Pattern: st.Pattern, N: 1})
	}
	return condKey(EventCondition{Kind: "event", Name: st.Name, Prop: st.Prop, Values: st.Values, Props: st.Props, N: 1})
}

// pageCounts are the "read at least n pages of any kind" candidates.
var pageCounts = []int{2, 3, 5}

// next ranks the conditions that could be added to seg. members are the
// units seg holds now. A tally over the members' events picks the
// exactCandidates most common; each of those is then counted exactly,
// as seg with it added. A plain condition that keeps the whole segment
// is left out.
func (ds *EventDataset) next(ctx context.Context, units, members []*unit, seg EventSegment, sessSource map[string]string) []EventCandidate {
	anyOf := seg.Match == "any"
	n := len(seg.Conditions)
	ordered := !anyOf && n > 0 && seg.Conditions[n-1].Kind == "sequence" && !seg.Conditions[n-1].Not &&
		len(seg.Conditions[n-1].Steps) < MaxSeqSteps
	have := map[string]bool{}
	for _, c := range seg.Conditions {
		if c.Kind == "sequence" {
			continue
		}
		if !c.Not {
			have[condKey(c)] = true
		}
	}
	pool := members
	if anyOf {
		// Under "any" a condition adds units: count over every unit.
		pool = units
	}

	type cand struct {
		cond  *EventCondition
		step  *SeqStep
		tally map[string]bool
	}
	cands := map[string]*cand{}
	// Events with properties among the pool: such an event stays a
	// candidate even when it narrows nothing, since its values can (the
	// sheet's drill, ADR-038).
	withProps := map[string]bool{}
	add := func(key string, mk func() *cand, vis string) {
		c := cands[key]
		if c == nil {
			c = mk()
			c.tally = map[string]bool{}
			cands[key] = c
		}
		c.tally[vis] = true
	}
	addCond := func(c EventCondition, vis string) {
		k := condKey(c)
		if have[k] {
			return
		}
		add(k, func() *cand { cc := c; return &cand{cond: &cc} }, vis)
	}
	addStep := func(st SeqStep, vis string) {
		add(stepKey(st), func() *cand { s := st; return &cand{step: &s} }, vis)
	}
	for _, u := range pool {
		pages := 0
		if !ordered && len(u.evs) > 0 {
			addCond(EventCondition{Kind: "came_from", Values: []string{u.source}}, u.visitor)
		}
		if !ordered {
			if p := ds.planOf(u); p != "" {
				addCond(EventCondition{Kind: "attr", Field: PlanField, Values: []string{p}}, u.visitor)
			}
		}
		for _, i := range u.evs {
			e := &ds.events[i]
			if !ordered {
				for _, f := range AttrFields {
					if v := e.Attr(f); v != "" {
						addCond(EventCondition{Kind: "attr", Field: f, Values: []string{v}}, u.visitor)
					}
				}
			}
			if ds.isPage(e) {
				pages++
				if e.P == "" {
					continue
				}
				if ordered {
					addStep(SeqStep{Kind: "pages", Pattern: PagePattern(e.P)}, u.visitor)
				} else {
					addCond(EventCondition{Kind: "pages", N: 1, Pattern: PagePattern(e.P)}, u.visitor)
				}
				continue
			}
			if e.E == "session_start" || e.E == "pageview" || e.E == "" {
				continue
			}
			if e.E == AuthEvent && !ordered {
				// The sign-in is offered as Signed in, not as an event.
				addCond(EventCondition{Kind: "signed_in"}, u.visitor)
				continue
			}
			if len(e.Props) > 0 {
				withProps[e.E] = true
			}
			if ordered {
				addStep(SeqStep{Kind: "event", Name: e.E}, u.visitor)
			} else {
				addCond(EventCondition{Kind: "event", N: 1, Name: e.E}, u.visitor)
			}
		}
		if !ordered {
			for _, pc := range pageCounts {
				if pages >= pc {
					addCond(EventCondition{Kind: "pages", N: pc}, u.visitor)
				}
			}
		}
	}

	list := make([]*cand, 0, len(cands))
	keys := map[*cand]string{}
	for k, c := range cands {
		list = append(list, c)
		keys[c] = k
	}
	sort.Slice(list, func(i, j int) bool {
		if len(list[i].tally) != len(list[j].tally) {
			return len(list[i].tally) > len(list[j].tally)
		}
		return keys[list[i]] < keys[list[j]]
	})
	if len(list) > exactCandidates {
		list = list[:exactCandidates]
	}
	whole := countVisitors(members)
	out := make([]EventCandidate, 0, len(list))
	for _, c := range list {
		trial := seg
		trial.Conditions = append([]EventCondition{}, seg.Conditions...)
		if c.step != nil {
			last := trial.Conditions[n-1]
			last.Steps = append(append([]SeqStep{}, last.Steps...), *c.step)
			trial.Conditions[n-1] = last
		} else {
			trial.Conditions = append(trial.Conditions, *c.cond)
		}
		var in []*unit
		for _, u := range pool {
			if ctx.Err() != nil {
				return nil
			}
			if ds.matchesWithin(u, trial, sessSource) {
				in = append(in, u)
			}
		}
		v := countVisitors(in)
		// A plain condition that keeps every member narrows nothing.
		if c.cond != nil && !anyOf && v == whole && !(c.cond.Kind == "event" && withProps[c.cond.Name] && len(c.cond.Props) == 0) {
			continue
		}
		out = append(out, EventCandidate{Condition: c.cond, Step: c.step, Visitors: v})
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Visitors > out[j].Visitors })
	if len(out) > maxCandidates {
		out = out[:maxCandidates]
	}
	return out
}
