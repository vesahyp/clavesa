package segments

import (
	"context"
	"sort"
)

// ValuesFor asks for the values of one event's properties, each counted
// as the first segment with that event and value added (the Add a step
// sheet drilled into an event, ADR-038).
type ValuesFor struct {
	Name string `json:"name"`
}

// EventValues are the values of an event's properties among the
// segment's visitors. Any is the event with no filter; each key lists
// its top values, each a candidate with a single "is" filter. In an
// ordered segment the candidates are next steps, else conditions.
type EventValues struct {
	Name string          `json:"name"`
	Any  EventCandidate  `json:"any"`
	Keys []EventValueKey `json:"keys"`
}

// EventValueKey is one property key with its values, most visitors first.
type EventValueKey struct {
	Key    string           `json:"key"`
	Values []EventValueCand `json:"values"`
}

// EventValueCand is one value with the candidate that picks it.
type EventValueCand struct {
	Value string `json:"value"`
	EventCandidate
}

// maxDrillCounts caps the exact counts of one drill.
const maxDrillCounts = 80

// values counts the drill of req.Values over seg (see next for the pool).
func (ds *EventDataset) values(ctx context.Context, units, members []*unit, seg EventSegment, sessSource map[string]string, name string) *EventValues {
	anyOf := seg.Match == "any"
	n := len(seg.Conditions)
	ordered := !anyOf && n > 0 && seg.Conditions[n-1].Kind == "sequence" && !seg.Conditions[n-1].Not &&
		len(seg.Conditions[n-1].Steps) < MaxSeqSteps
	pool := members
	if anyOf {
		pool = units
	}
	tally := map[string]map[string]map[string]bool{} // key -> value -> visitors
	for _, u := range pool {
		for _, i := range u.evs {
			e := &ds.events[i]
			if e.E != name {
				continue
			}
			for k, v := range e.Props {
				if v == "" {
					continue
				}
				if tally[k] == nil {
					tally[k] = map[string]map[string]bool{}
				}
				if tally[k][v] == nil {
					tally[k][v] = map[string]bool{}
				}
				tally[k][v][u.visitor] = true
			}
		}
	}
	cand := func(fs []PropFilter) EventCandidate {
		if ordered {
			return EventCandidate{Step: &SeqStep{Kind: "event", Name: name, Props: fs}}
		}
		return EventCandidate{Condition: &EventCondition{Kind: "event", N: 1, Name: name, Props: fs}}
	}
	count := func(c EventCandidate) int {
		trial := seg
		trial.Conditions = append([]EventCondition{}, seg.Conditions...)
		if c.Step != nil {
			last := trial.Conditions[n-1]
			last.Steps = append(append([]SeqStep{}, last.Steps...), *c.Step)
			trial.Conditions[n-1] = last
		} else {
			trial.Conditions = append(trial.Conditions, *c.Condition)
		}
		var in []*unit
		for _, u := range pool {
			if ctx.Err() != nil {
				return 0
			}
			if ds.matchesWithin(u, trial, sessSource) {
				in = append(in, u)
			}
		}
		return countVisitors(in)
	}
	out := &EventValues{Name: name, Any: cand(nil), Keys: []EventValueKey{}}
	out.Any.Visitors = count(out.Any)

	keys := make([]string, 0, len(tally))
	for k := range tally {
		keys = append(keys, k)
	}
	// The key most visitors carry first.
	reach := func(k string) int {
		seen := map[string]bool{}
		for _, vs := range tally[k] {
			for v := range vs {
				seen[v] = true
			}
		}
		return len(seen)
	}
	sort.Slice(keys, func(i, j int) bool {
		ri, rj := reach(keys[i]), reach(keys[j])
		if ri != rj {
			return ri > rj
		}
		return keys[i] < keys[j]
	})
	budget := maxDrillCounts
	for _, k := range keys {
		vals := make([]string, 0, len(tally[k]))
		for v := range tally[k] {
			vals = append(vals, v)
		}
		sort.Slice(vals, func(i, j int) bool {
			a, b := len(tally[k][vals[i]]), len(tally[k][vals[j]])
			if a != b {
				return a > b
			}
			return vals[i] < vals[j]
		})
		if len(vals) > topEventValues {
			vals = vals[:topEventValues]
		}
		vk := EventValueKey{Key: k, Values: []EventValueCand{}}
		for _, v := range vals {
			if budget == 0 {
				break
			}
			budget--
			c := cand([]PropFilter{{Key: k, Op: "is", Values: []string{v}}})
			c.Visitors = count(c)
			vk.Values = append(vk.Values, EventValueCand{Value: v, EventCandidate: c})
		}
		sort.SliceStable(vk.Values, func(i, j int) bool { return vk.Values[i].Visitors > vk.Values[j].Visitors })
		out.Keys = append(out.Keys, vk)
	}
	return out
}
