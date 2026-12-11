// Package segments evaluates segment definitions over the rows of a
// sessions dataset (ADR-037). A definition is JSON conditions over a fixed
// list of fields; it is evaluated in memory and never becomes SQL.
package segments

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Limits on a request (ADR-037 point 2). The work of a request grows with
// sessions x pages x values, so the values of all its segments together
// are capped too (MaxRequestValues), not only per condition.
const (
	MaxSegments      = 52 // 2 from the page (A and B) and 50 saved
	MaxConditions    = 30
	MaxValues        = 50
	MaxRequestValues = 500
	MaxValueLen      = 200
	MaxNameLen       = 80
	MaxDays          = 800
	topValues        = 30
	topDetail        = 10
)

// The columns a sessions dataset returns, by name. Only the first three
// are required.
const (
	ColSession  = "session_id"
	ColVisitor  = "visitor_id"
	ColDay      = "day"
	ColLanding  = "landing_page"
	ColReferrer = "referrer"
	ColSource   = "source"
	ColCountry  = "country"
	ColDevice   = "device"
	ColBrowser  = "browser"
	ColPages    = "pages"
)

// None is how an empty value shows, and the value that matches it.
const None = "(none)"

// Field kinds.
const (
	KindChoice = "choice"
	KindText   = "text"
	KindNumber = "number"
)

var textOps = []string{"is", "is_not", "contains", "not_contains", "starts_with"}
var choiceOps = []string{"is", "is_not"}
var numberOps = []string{"gte", "lte", "is"}

// fieldSpec is one field a condition may name.
type fieldSpec struct {
	name   string
	label  string
	kind   string
	column string // the dataset column it needs; "" for a derived field
}

// fields is the fixed list, in the order the page shows them.
var fields = []fieldSpec{
	{"source", "Source", KindChoice, ColSource},
	{"referrer", "Referrer", KindText, ColReferrer},
	{"landing_page", "Landing page", KindText, ColLanding},
	{"page", "Page visited", KindText, ColPages},
	{"country", "Country", KindChoice, ColCountry},
	{"device", "Device", KindChoice, ColDevice},
	{"browser", "Browser", KindChoice, ColBrowser},
	{"visitor_type", "New or returning", KindChoice, ""},
	{"visits", "Visits in range", KindNumber, ""},
}

// fieldIndex is each field's position in fields, which is also its
// position in a session's values.
var fieldIndex = func() map[string]int {
	m := map[string]int{}
	for i, f := range fields {
		m[f.name] = i
	}
	return m
}()

var (
	pageIdx        = fieldIndex["page"]
	visitsIdx      = fieldIndex["visits"]
	visitorTypeIdx = fieldIndex["visitor_type"]
)

func fieldByName(name string) (fieldSpec, bool) {
	i, ok := fieldIndex[name]
	if !ok {
		return fieldSpec{}, false
	}
	return fields[i], true
}

func opsFor(kind string) []string {
	switch kind {
	case KindText:
		return textOps
	case KindNumber:
		return numberOps
	}
	return choiceOps
}

// Condition is one test, or a group of conditions when Match is set.
type Condition struct {
	Field      string      `json:"field,omitempty"`
	Op         string      `json:"op,omitempty"`
	Values     []string    `json:"values,omitempty"`
	Match      string      `json:"match,omitempty"`
	Conditions []Condition `json:"conditions,omitempty"`
}

// Definition is a segment: its conditions joined by Match ("all" = AND,
// "any" = OR). No conditions matches every session.
type Definition struct {
	Name       string      `json:"name,omitempty"`
	Match      string      `json:"match"`
	Conditions []Condition `json:"conditions"`
}

// Validate checks a definition against the fixed fields, the ops of each
// field kind and the limits.
func (d Definition) Validate() error {
	if len(d.Name) > MaxNameLen {
		return fmt.Errorf("segment name longer than %d characters", MaxNameLen)
	}
	n := 0
	return validateGroup(d.Match, d.Conditions, 0, &n)
}

// ValueCount is how many values the definition's conditions hold.
func (d Definition) ValueCount() int { return countValues(d.Conditions) }

func countValues(conds []Condition) int {
	n := 0
	for _, c := range conds {
		n += len(c.Values) + countValues(c.Conditions)
	}
	return n
}

func validMatch(m string) bool { return m == "all" || m == "any" || m == "" }

func isGroup(c Condition) bool { return c.Match != "" || len(c.Conditions) > 0 }

func validateGroup(match string, conds []Condition, depth int, n *int) error {
	if !validMatch(match) {
		return fmt.Errorf("match must be \"all\" or \"any\", not %q", match)
	}
	for _, c := range conds {
		*n++
		if *n > MaxConditions {
			return fmt.Errorf("more than %d conditions", MaxConditions)
		}
		if isGroup(c) {
			if depth >= 1 {
				return errors.New("a group inside a group is not supported")
			}
			if c.Field != "" || c.Op != "" || len(c.Values) > 0 {
				return errors.New("a group has match and conditions, not field, op or values")
			}
			if err := validateGroup(c.Match, c.Conditions, depth+1, n); err != nil {
				return err
			}
			continue
		}
		f, ok := fieldByName(c.Field)
		if !ok {
			return fmt.Errorf("unknown field %q", c.Field)
		}
		okOp := false
		for _, op := range opsFor(f.kind) {
			if op == c.Op {
				okOp = true
			}
		}
		if !okOp {
			return fmt.Errorf("op %q is not allowed for field %s", c.Op, c.Field)
		}
		if len(c.Values) == 0 {
			return fmt.Errorf("condition on %s has no value", c.Field)
		}
		if len(c.Values) > MaxValues {
			return fmt.Errorf("condition on %s has more than %d values", c.Field, MaxValues)
		}
		for _, v := range c.Values {
			if len(v) > MaxValueLen {
				return fmt.Errorf("a value of %s is longer than %d characters", c.Field, MaxValueLen)
			}
			if f.kind == KindNumber {
				if _, err := strconv.Atoi(strings.TrimSpace(v)); err != nil {
					return fmt.Errorf("%s takes a whole number, not %q", c.Field, v)
				}
			}
		}
		if f.kind == KindNumber && len(c.Values) != 1 {
			return fmt.Errorf("%s takes one value", c.Field)
		}
	}
	return nil
}

// session is one row of the dataset. vals and low hold each field's
// value by its index in fields (page and visits are not kept there).
type session struct {
	id       string
	visitor  int
	day      string
	vals     []string
	low      []string
	pages    []string
	pagesLow []string
}

// Dataset is the parsed rows of a sessions dataset. It is only read after
// Load, so one Dataset may serve concurrent requests.
type Dataset struct {
	sessions []session
	has      []bool // by field index: the dataset has its column
	min, max string
	// Rows is how many rows the dataset had.
	Rows int
	// Skipped is how many rows had no session id, visitor id or valid day.
	Skipped int
	// Duplicates is how many rows repeated a session id (the first is kept).
	Duplicates int
}

// Load parses a query result into a Dataset. It needs the columns
// session_id, visitor_id and day; the other columns are optional.
//
// visitor_type: a visitor's earliest session in the data is "new" (by
// day, then by session id, since a row has no time of day), every later
// one "returning". The data is the window the source keeps, so "new"
// means new in that window.
func Load(columns []string, rows [][]string) (*Dataset, error) {
	idx := map[string]int{}
	for i, c := range columns {
		idx[strings.ToLower(strings.TrimSpace(c))] = i
	}
	for _, need := range []string{ColSession, ColVisitor, ColDay} {
		if _, ok := idx[need]; !ok {
			return nil, fmt.Errorf("the sessions dataset has no %q column (ADR-037 lists the columns)", need)
		}
	}
	ds := &Dataset{has: make([]bool, len(fields)), Rows: len(rows)}
	for i, f := range fields {
		if f.column == "" {
			ds.has[i] = true
			continue
		}
		_, ds.has[i] = idx[f.column]
	}
	get := func(row []string, col string) string {
		i, ok := idx[col]
		if !ok || i >= len(row) {
			return ""
		}
		return strings.TrimSpace(row[i])
	}
	visitors := map[string]int{}
	first := []int{} // per visitor: the index of its earliest session
	seen := map[string]bool{}
	for _, row := range rows {
		sid, vid, day := get(row, ColSession), get(row, ColVisitor), get(row, ColDay)
		if len(day) > 10 {
			day = day[:10]
		}
		if sid == "" || vid == "" || !validDay(day) {
			ds.Skipped++
			continue
		}
		if seen[sid] {
			ds.Duplicates++
			continue
		}
		seen[sid] = true
		s := session{id: sid, day: day, vals: make([]string, len(fields)), low: make([]string, len(fields))}
		for i, f := range fields {
			if f.column == "" || f.column == ColPages {
				continue
			}
			s.vals[i] = get(row, f.column)
			s.low[i] = strings.ToLower(s.vals[i])
		}
		for _, p := range strings.Fields(get(row, ColPages)) {
			s.pages = append(s.pages, p)
			s.pagesLow = append(s.pagesLow, strings.ToLower(p))
		}
		n := len(ds.sessions)
		v, ok := visitors[vid]
		if !ok {
			v = len(first)
			visitors[vid] = v
			first = append(first, n)
		} else if f := ds.sessions[first[v]]; day < f.day || (day == f.day && sid < f.id) {
			first[v] = n
		}
		s.visitor = v
		ds.sessions = append(ds.sessions, s)
		if ds.min == "" || day < ds.min {
			ds.min = day
		}
		if day > ds.max {
			ds.max = day
		}
	}
	for i := range ds.sessions {
		vt := "returning"
		if first[ds.sessions[i].visitor] == i {
			vt = "new"
		}
		ds.sessions[i].vals[visitorTypeIdx] = vt
		ds.sessions[i].low[visitorTypeIdx] = vt
	}
	return ds, nil
}

func validDay(s string) bool {
	_, err := time.Parse("2006-01-02", s)
	return err == nil
}

// Request is one evaluation: a range of days (inclusive) and segments.
// Saved asks the service to add the dashboard's saved segments after
// Segments (the segments package does not read it).
type Request struct {
	Start    string       `json:"start,omitempty"`
	End      string       `json:"end,omitempty"`
	Segments []Definition `json:"segments"`
	Detail   bool         `json:"detail,omitempty"`
	Saved    bool         `json:"saved,omitempty"`
}

// Day is one day of counts.
type Day struct {
	Day      string `json:"day"`
	Sessions int    `json:"sessions"`
	Visitors int    `json:"visitors"`
	// New (event sources only): the visitors of the day first seen in
	// the range that day. Visitors - New came back.
	New int `json:"new,omitempty"`
}

// Counts are the sessions and visitors of a set of sessions.
type Counts struct {
	Sessions int   `json:"sessions"`
	Visitors int   `json:"visitors"`
	Daily    []Day `json:"daily"`
}

// Value is one value of a field with its sessions.
type Value struct {
	Value    string `json:"value"`
	Sessions int    `json:"sessions"`
}

// SegmentResult is the size of one segment.
type SegmentResult struct {
	Name string `json:"name,omitempty"`
	Counts
	Top   map[string][]Value `json:"top,omitempty"`
	Error string             `json:"error,omitempty"`
}

// Field is one field the dataset has, with its common values.
type Field struct {
	Name   string   `json:"name"`
	Label  string   `json:"label"`
	Kind   string   `json:"kind"`
	Ops    []string `json:"ops"`
	Values []Value  `json:"values"`
}

// Range is the evaluated range and the range of the data.
type Range struct {
	Start string `json:"start"`
	End   string `json:"end"`
	Min   string `json:"min"`
	Max   string `json:"max"`
}

// Result is the answer to a Request.
type Result struct {
	Range    Range           `json:"range"`
	Rows     int             `json:"rows"`
	Total    Counts          `json:"total"`
	Fields   []Field         `json:"fields"`
	Segments []SegmentResult `json:"segments"`
}

// DefaultDays is the range when a request gives none.
const DefaultDays = 30

// ValidateRequest checks the segments of a request and the limits on the
// request as a whole.
func ValidateRequest(req Request) error {
	if len(req.Segments) > MaxSegments {
		return fmt.Errorf("more than %d segments", MaxSegments)
	}
	total := 0
	for i, d := range req.Segments {
		if err := d.Validate(); err != nil {
			return fmt.Errorf("segment %d: %w", i+1, err)
		}
		total += d.ValueCount()
	}
	if total > MaxRequestValues {
		return fmt.Errorf("the segments hold %d values; at most %d per request", total, MaxRequestValues)
	}
	return nil
}

// Evaluate answers req over ds. It stops with ctx's error when ctx ends.
func (ds *Dataset) Evaluate(ctx context.Context, req Request) (*Result, error) {
	if err := ValidateRequest(req); err != nil {
		return nil, err
	}
	start, end, err := ds.resolveRange(req.Start, req.End)
	if err != nil {
		return nil, err
	}
	days := dayList(start, end)

	// The sessions in range, and each visitor's sessions in range.
	var in []int
	visits := map[int]int{}
	for i, s := range ds.sessions {
		if s.day >= start && s.day <= end {
			in = append(in, i)
			visits[s.visitor]++
		}
	}
	out := &Result{
		Range:    Range{Start: start, End: end, Min: ds.min, Max: ds.max},
		Rows:     len(ds.sessions),
		Total:    ds.count(in, days),
		Segments: []SegmentResult{},
	}
	out.Fields = ds.fieldValues(in)
	for _, d := range req.Segments {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		g := compile(d.Match, d.Conditions)
		var match []int
		for k, i := range in {
			if k%4096 == 0 && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if g.match(&ds.sessions[i], visits) {
				match = append(match, i)
			}
		}
		r := SegmentResult{Name: d.Name, Counts: ds.count(match, days)}
		if req.Detail {
			r.Top = map[string][]Value{}
			for _, f := range []string{"landing_page", "page", "source", "country", "device", "referrer"} {
				if ds.has[fieldIndex[f]] {
					r.Top[f] = ds.top(match, fieldIndex[f], topDetail)
				}
			}
		}
		out.Segments = append(out.Segments, r)
	}
	return out, nil
}

func (ds *Dataset) resolveRange(start, end string) (string, string, error) {
	if start != "" && !validDay(start) {
		return "", "", fmt.Errorf("start %q is not a yyyy-mm-dd day", start)
	}
	if end != "" && !validDay(end) {
		return "", "", fmt.Errorf("end %q is not a yyyy-mm-dd day", end)
	}
	if end == "" {
		end = ds.max
		if end == "" {
			end = time.Now().UTC().Format("2006-01-02")
		}
	}
	if start == "" {
		e, _ := time.Parse("2006-01-02", end)
		start = e.AddDate(0, 0, -(DefaultDays - 1)).Format("2006-01-02")
	}
	if start > end {
		return "", "", fmt.Errorf("start %s is after end %s", start, end)
	}
	if len(dayList(start, end)) > MaxDays {
		return "", "", fmt.Errorf("the range is longer than %d days", MaxDays)
	}
	return start, end, nil
}

func dayList(start, end string) []string {
	s, _ := time.Parse("2006-01-02", start)
	e, _ := time.Parse("2006-01-02", end)
	var out []string
	for d := s; !d.After(e) && len(out) <= MaxDays; d = d.AddDate(0, 0, 1) {
		out = append(out, d.Format("2006-01-02"))
	}
	return out
}

func (ds *Dataset) count(idx []int, days []string) Counts {
	perDay := map[string]int{}
	perDayVis := map[string]map[int]bool{}
	vis := map[int]bool{}
	for _, i := range idx {
		s := ds.sessions[i]
		perDay[s.day]++
		if perDayVis[s.day] == nil {
			perDayVis[s.day] = map[int]bool{}
		}
		perDayVis[s.day][s.visitor] = true
		vis[s.visitor] = true
	}
	c := Counts{Sessions: len(idx), Visitors: len(vis), Daily: make([]Day, 0, len(days))}
	for _, d := range days {
		c.Daily = append(c.Daily, Day{Day: d, Sessions: perDay[d], Visitors: len(perDayVis[d])})
	}
	return c
}

func (ds *Dataset) fieldValues(in []int) []Field {
	var out []Field
	for i, f := range fields {
		if !ds.has[i] {
			continue
		}
		fv := Field{Name: f.name, Label: f.label, Kind: f.kind, Ops: opsFor(f.kind), Values: []Value{}}
		if f.kind != KindNumber {
			fv.Values = ds.top(in, i, topValues)
		}
		out = append(out, fv)
	}
	return out
}

// top is the n values of field fi with the most sessions among idx.
func (ds *Dataset) top(idx []int, fi int, n int) []Value {
	cnt := map[string]int{}
	for _, i := range idx {
		s := &ds.sessions[i]
		if fi == pageIdx {
			for _, p := range s.pages {
				cnt[p]++
			}
			continue
		}
		v := s.vals[fi]
		if v == "" {
			v = None
		}
		cnt[v]++
	}
	out := make([]Value, 0, len(cnt))
	for v, c := range cnt {
		out = append(out, Value{Value: v, Sessions: c})
	}
	sort.Slice(out, func(a, b int) bool {
		if out[a].Sessions != out[b].Sessions {
			return out[a].Sessions > out[b].Sessions
		}
		return out[a].Value < out[b].Value
	})
	if len(out) > n {
		out = out[:n]
	}
	return out
}

// compiled is a definition ready to test: fields resolved to their index,
// values lower-cased and trimmed once.
type compiled struct {
	any   bool
	conds []compiled
	leaf  bool
	field int
	op    string
	want  []string
	num   int
}

func compile(match string, conds []Condition) compiled {
	g := compiled{any: match == "any"}
	for _, c := range conds {
		if isGroup(c) {
			g.conds = append(g.conds, compile(c.Match, c.Conditions))
			continue
		}
		l := compiled{leaf: true, field: fieldIndex[c.Field], op: c.Op}
		if l.field == visitsIdx {
			l.num, _ = strconv.Atoi(strings.TrimSpace(c.Values[0]))
		}
		for _, v := range c.Values {
			w := strings.ToLower(strings.TrimSpace(v))
			if w == strings.ToLower(None) {
				w = ""
			}
			l.want = append(l.want, w)
		}
		g.conds = append(g.conds, l)
	}
	return g
}

func (g *compiled) match(s *session, visits map[int]int) bool {
	if g.leaf {
		return g.test(s, visits)
	}
	if len(g.conds) == 0 {
		return true
	}
	for i := range g.conds {
		ok := g.conds[i].match(s, visits)
		if g.any && ok {
			return true
		}
		if !g.any && !ok {
			return false
		}
	}
	return !g.any
}

func (l *compiled) test(s *session, visits map[int]int) bool {
	if l.field == visitsIdx {
		got := visits[s.visitor]
		switch l.op {
		case "gte":
			return got >= l.num
		case "lte":
			return got <= l.num
		default:
			return got == l.num
		}
	}
	var hit bool
	if l.field == pageIdx {
		if len(s.pagesLow) == 0 {
			hit = l.anyHit("")
		}
		for _, h := range s.pagesLow {
			if hit = l.anyHit(h); hit {
				break
			}
		}
	} else {
		hit = l.anyHit(s.low[l.field])
	}
	if l.op == "is_not" || l.op == "not_contains" {
		return !hit
	}
	return hit
}

// anyHit is the positive test of the op against any wanted value; is_not
// and not_contains negate it over all the session's values.
func (l *compiled) anyHit(have string) bool {
	for _, want := range l.want {
		switch {
		case want == "":
			if have == "" {
				return true
			}
		case l.op == "is" || l.op == "is_not":
			if have == want {
				return true
			}
		case l.op == "contains" || l.op == "not_contains":
			if strings.Contains(have, want) {
				return true
			}
		case l.op == "starts_with":
			if strings.HasPrefix(have, want) {
				return true
			}
		}
	}
	return false
}
