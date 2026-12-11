package segments

// Split one row of the narrowing column by a property (ADR-038, mockup
// C): an event condition or an event step with "split": "<key>" gets,
// in its EventStep, a row per value of that key: the visitors of the
// row with that value at this step, and how many of them reach the last
// row. A visitor whose events at this step carry two values counts
// under both.

import (
	"context"
	"fmt"
	"sort"
)

// EventSplit is one value of a split row.
type EventSplit struct {
	Value    string `json:"value"`
	Visitors int    `json:"visitors"`
	// Last: of these, the visitors who reach the last row.
	Last int `json:"last"`
}

// validateSplit allows at most one split per segment, on an event only.
func validateSplit(s EventSegment) error {
	n := 0
	for _, c := range s.Conditions {
		if c.Split != "" {
			if c.Kind != "event" {
				return fmt.Errorf("split: only an event step can be split")
			}
			n++
			if len(c.Split) > MaxValueLen {
				return fmt.Errorf("a value is longer than %d characters", MaxValueLen)
			}
		}
		for _, st := range c.Steps {
			if st.Split != "" {
				if st.Kind != "event" {
					return fmt.Errorf("split: only an event step can be split")
				}
				n++
				if len(st.Split) > MaxValueLen {
					return fmt.Errorf("a value is longer than %d characters", MaxValueLen)
				}
			}
		}
	}
	if n > 1 {
		return fmt.Errorf("split: one step per segment")
	}
	return nil
}

// rowRef is where a row of the column comes from: a condition, and the
// step of a sequence (-1 for a plain condition).
type rowRef struct{ cond, step int }

func rowRefs(conds []EventCondition) []rowRef {
	var out []rowRef
	for i, c := range conds {
		if c.Kind != "sequence" {
			out = append(out, rowRef{i, -1})
			continue
		}
		for k := range c.Steps {
			out = append(out, rowRef{i, k})
		}
	}
	return out
}

// withFilter is seg with one more filter on the condition or step at ref.
func withFilter(seg EventSegment, ref rowRef, f PropFilter) EventSegment {
	out := seg
	out.Conditions = append([]EventCondition{}, seg.Conditions...)
	c := out.Conditions[ref.cond]
	if ref.step < 0 {
		c.Props = append(append([]PropFilter{}, c.Props...), f)
	} else {
		c.Steps = append([]SeqStep{}, c.Steps...)
		st := c.Steps[ref.step]
		st.Props = append(append([]PropFilter{}, st.Props...), f)
		c.Steps[ref.step] = st
	}
	out.Conditions[ref.cond] = c
	return out
}

// split fills the Split of the row that carries one. members are the
// units of each row (rowIn[r]).
func (ds *EventDataset) split(ctx context.Context, units []*unit, seg EventSegment, sessSource map[string]string, out []EventStep, rowIn [][]*unit) {
	refs := rowRefs(seg.Conditions)
	for r, ref := range refs {
		c := seg.Conditions[ref.cond]
		key, name, fs := c.Split, c.Name, filtersOf(c.Prop, c.Values, c.Props)
		if ref.step >= 0 {
			st := c.Steps[ref.step]
			key, name, fs = st.Split, st.Name, filtersOf(st.Prop, st.Values, st.Props)
		}
		if key == "" {
			continue
		}
		tally := map[string]map[string]bool{}
		for _, u := range rowIn[r] {
			for _, i := range u.evs {
				e := &ds.events[i]
				if e.E != name || !propsPass(fs, e.Props) {
					continue
				}
				v, ok := e.Props[key]
				if !ok || v == "" {
					continue
				}
				if tally[v] == nil {
					tally[v] = map[string]bool{}
				}
				tally[v][u.visitor] = true
			}
		}
		vals := make([]string, 0, len(tally))
		for v := range tally {
			vals = append(vals, v)
		}
		sort.Slice(vals, func(i, j int) bool {
			if len(tally[vals[i]]) != len(tally[vals[j]]) {
				return len(tally[vals[i]]) > len(tally[vals[j]])
			}
			return vals[i] < vals[j]
		})
		if len(vals) > topEventValues {
			vals = vals[:topEventValues]
		}
		res := make([]EventSplit, 0, len(vals))
		for _, v := range vals {
			trial := withFilter(seg, ref, PropFilter{Key: key, Op: "is", Values: []string{v}})
			tp, _ := rowConditions(trial.Conditions)
			row := trial
			row.Conditions = tp[r]
			var in, last []*unit
			for _, u := range units {
				if ctx.Err() != nil {
					return
				}
				if ds.matchesWithin(u, row, sessSource) {
					in = append(in, u)
					if ds.matchesWithin(u, trial, sessSource) {
						last = append(last, u)
					}
				}
			}
			res = append(res, EventSplit{Value: v, Visitors: countVisitors(in), Last: countVisitors(last)})
		}
		sort.SliceStable(res, func(i, j int) bool { return res[i].Visitors > res[j].Visitors })
		out[r].Split = res
	}
}
