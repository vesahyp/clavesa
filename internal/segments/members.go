package segments

// The member list of a segment (ADR-042): in scope people, the known
// users who match the first segment, each with the fields of the app's
// user store, the last visit, the visits in the range, and whether the
// account had no visit in the range.

import (
	"encoding/json"
	"slices"
	"sort"
	"strings"
	"time"
)

// MembersPageSize is the rows of one page of a member list, when the
// request gives no members_limit.
const MembersPageSize = 50

// MaxMembers caps the rows of one page (members_limit): the page's
// Download CSV asks for this many.
const MaxMembers = 5000

// MaxMembersBytes caps the size of one page in a response. The hosted
// Lambda answers at most 6 MB, the answer's JSON inside a JSON string
// (each quote and backslash escaped once more), and the rest of the
// segment answer needs room too: 2.5 MB of members, measured that way,
// leaves it.
const MaxMembersBytes = 2_500_000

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

// EventMembers is the member list of the first segment. In a response
// it is one page of the members with a visit: the accounts with no
// visit are only counted (ADR-042, amended 2026-12-18). The CLI
// (AllMembers) gets every member, the no-visit accounts last.
type EventMembers struct {
	Columns []string `json:"columns"`
	Rows    []Member `json:"rows"`
	// Visited and NoVisit count all members, also the ones not in Rows.
	Visited int `json:"visited"`
	NoVisit int `json:"no_visit"`
	// Offset is the place of Rows[0] among the members with a visit, in
	// the order of Sort.
	Offset int    `json:"offset"`
	Sort   string `json:"sort"`
	// Truncated: the page ends before its MembersLimit rows to stay
	// under MaxMembersBytes.
	Truncated bool `json:"truncated,omitempty"`
}

// NoVisitMeaning is what "no visit" means for the accounts of r with no
// event in its range, as the page says it (ui noVisit.ts): before the
// first sign-in in the data, the data cannot see an account come.
func (r *EventResult) NoVisitMeaning() string {
	switch {
	case r.SignInStart == "":
		return "not seen signed in: the data has no sign-in yet"
	case r.SignInStart > r.Range.Start:
		return "not seen signed in since " + r.SignInStart + ", when sign-in tracking began"
	}
	return "with no visit in this range"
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

// memberRow is a member before its fields are read: enough to sort.
type memberRow struct {
	u    *unit
	last int64 // 0: no event in the data
}

// members lists us (the matching units of scope people). A request gets
// one page of the members with a visit, in the order req.MembersSort
// asks; the no-visit accounts are only counted. With req.AllMembers
// (the CLI) the answer holds every member: the ones with a visit first,
// the most visits first, then the no-visit accounts, newest last visit
// first. Only the rows of the page are built, so a segment of millions
// sorts small records and sends one page.
func (ds *EventDataset) members(us []*unit, end string, req EventRequest) *EventMembers {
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
	rows := make([]memberRow, 0, len(us))
	for _, u := range us {
		if u.noVisit() {
			out.NoVisit++
			if !req.AllMembers {
				continue
			}
		} else {
			out.Visited++
		}
		rows = append(rows, memberRow{u: u, last: last[u.visitor]})
	}
	key, desc := ds.memberSort(req.MembersSort)
	if req.AllMembers {
		key, desc = "visits", true
	}
	out.Sort = key
	if desc {
		out.Sort = "-" + key
	}
	col := -1
	for i, c := range out.Columns {
		if c == key {
			col = i
		}
	}
	field := func(r memberRow) string {
		if f := ds.userFields[r.u.visitor]; col < len(f) {
			return f[col]
		}
		return ""
	}
	sort.SliceStable(rows, func(i, j int) bool {
		a, b := rows[i], rows[j]
		if an, bn := a.u.noVisit(), b.u.noVisit(); an != bn {
			return !an
		}
		c := 0
		switch key {
		case "visits":
			c = len(a.u.sessions) - len(b.u.sessions)
		case "last_visit":
			// No last visit goes last in both directions.
			if (a.last == 0) != (b.last == 0) {
				return a.last != 0
			}
			if a.last > b.last {
				c = 1
			} else if a.last < b.last {
				c = -1
			}
		default:
			x, y := field(a), field(b)
			if (x == "") != (y == "") {
				return x != ""
			}
			c = strings.Compare(x, y)
		}
		if c != 0 {
			return (c > 0) == desc
		}
		if key != "last_visit" && a.last != b.last {
			return a.last > b.last
		}
		return a.u.visitor < b.u.visitor
	})
	if !req.AllMembers {
		limit := req.MembersLimit
		if limit <= 0 {
			limit = MembersPageSize
		}
		limit = min(limit, MaxMembers)
		off := len(rows)
		if req.MembersPage >= 0 && req.MembersPage <= len(rows)/limit {
			off = min(req.MembersPage*limit, len(rows))
		}
		out.Offset = off
		rows = rows[off:min(off+limit, len(rows))]
	}
	size := 0
	for _, r := range rows {
		m := Member{ID: r.u.visitor, Visits: len(r.u.sessions), NoVisit: r.u.noVisit(), Fields: make([]string, len(out.Columns))}
		copy(m.Fields, ds.userFields[r.u.visitor])
		if r.last != 0 {
			m.LastVisit = time.Unix(r.last, 0).In(ds.loc).Format("2006-01-02 15:04")
		}
		if !req.AllMembers {
			if size += wireSize(m); size > MaxMembersBytes {
				out.Truncated = true
				break
			}
		}
		out.Rows = append(out.Rows, m)
	}
	return out
}

// memberSort reads a members_sort: the key and whether it runs from the
// largest down. The default is the most visits first.
func (ds *EventDataset) memberSort(s string) (string, bool) {
	desc := strings.HasPrefix(s, "-")
	key := strings.TrimPrefix(s, "-")
	switch {
	case key == "visits" || key == "last_visit":
		return key, desc
	case key != "" && slices.Contains(ds.userCols, key):
		return key, desc
	}
	return "visits", true
}

// wireSize is the size of m in the hosted Lambda's response: its JSON,
// with each quote and backslash counted twice (the response is a JSON
// string in the Lambda's own JSON).
func wireSize(m Member) int {
	b, _ := json.Marshal(m)
	s := string(b)
	return len(b) + strings.Count(s, `"`) + strings.Count(s, `\`) + 1
}
