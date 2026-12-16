package segments

// The member list of a segment (ADR-042): in scope people, the known
// users who match the first segment, each with the fields of the app's
// user store, the last visit, the visits in the range, and whether the
// account had no visit in the range.

import (
	"sort"
	"time"
)

// MaxMembers caps the rows of one member list.
const MaxMembers = 5000

// MaxMemberFields caps the user-store columns a member carries.
const MaxMemberFields = 20

// Member is one known user of a segment.
type Member struct {
	// ID is the person's keyed id: stable, never the raw user id.
	ID string `json:"id"`
	// Fields are the user store's values, in the order of
	// EventMembers.Columns; empty for a user not in the store.
	Fields []string `json:"fields"`
	// LastVisit is the newest event of the person up to the range's end,
	// "yyyy-mm-dd hh:mm" in the workspace's zone; "" when there is none
	// in the data (the extract reaches 90 days back).
	LastVisit string `json:"last_visit"`
	// Visits are the person's sessions in the range.
	Visits int `json:"visits"`
	// NoVisit: an account of the user store with no event in the range.
	// It matches the segment, but is no person of the range (ADR-041).
	NoVisit bool `json:"no_visit,omitempty"`
}

// EventMembers is the member list of the first segment.
type EventMembers struct {
	Columns   []string `json:"columns"`
	Rows      []Member `json:"rows"`
	Truncated bool     `json:"truncated,omitempty"`
}

// SetUserFields gives the dataset the user store's other columns (the
// identifying fields of the member list): their names, and the values
// of each keyed user id in that order.
func (ds *EventDataset) SetUserFields(cols []string, fields map[string][]string) {
	if len(cols) > MaxMemberFields {
		cols = cols[:MaxMemberFields]
	}
	ds.userCols, ds.userFields = cols, fields
}

// members lists us (the matching units of scope people): the ones with a
// visit first, the most visits first, then the no-visit accounts, newest
// last visit first.
func (ds *EventDataset) members(us []*unit, end string) *EventMembers {
	last := map[string]int64{}
	for i := range ds.events {
		e := &ds.events[i]
		if e.Pn == "" || ds.dayOf(e.T) > end {
			continue
		}
		if e.T > last[e.Pn] {
			last[e.Pn] = e.T
		}
	}
	out := &EventMembers{Columns: append([]string{}, ds.userCols...), Rows: []Member{}}
	if out.Columns == nil {
		out.Columns = []string{}
	}
	for _, u := range us {
		m := Member{ID: u.visitor, Visits: len(u.sessions), NoVisit: u.noVisit(), Fields: make([]string, len(out.Columns))}
		copy(m.Fields, ds.userFields[u.visitor])
		if t, ok := last[u.visitor]; ok {
			m.LastVisit = time.Unix(t, 0).In(ds.loc).Format("2006-01-02 15:04")
		}
		out.Rows = append(out.Rows, m)
	}
	sort.SliceStable(out.Rows, func(i, j int) bool {
		a, b := out.Rows[i], out.Rows[j]
		if a.NoVisit != b.NoVisit {
			return !a.NoVisit
		}
		if a.Visits != b.Visits {
			return a.Visits > b.Visits
		}
		if a.LastVisit != b.LastVisit {
			return a.LastVisit > b.LastVisit
		}
		return a.ID < b.ID
	})
	if len(out.Rows) > MaxMembers {
		out.Rows, out.Truncated = out.Rows[:MaxMembers], true
	}
	return out
}
