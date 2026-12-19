package segments

// Segments over events (ADR-038, slice 1). A source is the event rows of
// a Ready table (fact_events, events_typed): one row per tracker beacon,
// with the visitor and session ids already keyed (HMAC) by the Mac. A
// segment is a flat list of conditions, all or any, each of them one of
// six kinds: came_from, pages, event, attr, sequence, signed_in. Every
// condition is evaluated over a visitor's events in the range (scope
// "visitors"), over one session's (scope "sessions"), or over a person's
// (scope "people": a known user on all browsers, plus the users of
// the app's own user store with no events in the range; a browser that
// never signed in is no person). Nothing here
// becomes SQL.

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Limits on an event request.
const (
	MaxEventSegments   = 2
	MaxEventConditions = 12
	MaxEventCount      = 1000
	MaxEventDays       = 400
	topEventValues     = 20
	// topEventNames: every event name of a site, up to 500 (ecarbrowser.fi
	// has 384 in 90 days), so a rare one that matters (an alert email
	// click) can be picked; the page lists the top 20, then A to Z.
	topEventNames = 500
)

// Event is one tracker beacon of a source.
type Event struct {
	V       string            // visitor (keyed)
	S       string            // session (keyed)
	T       int64             // unix seconds, UTC
	E       string            // event name
	P       string            // page path, no query string
	Host    string            // referrer host, "" when none
	Country string            // two letters, or ""
	Device  string            // mobile, desktop, tablet, or ""
	Lang    string            // browser language ("fi-FI", "en"), or "" (ADR-040)
	Props   map[string]string // the event's properties (ADR-039)
	// Pn is the person (keyed): the signed-in user the event belongs to,
	// "" when it is anonymous. An anonymous event belongs to no person,
	// only to its visitor (ADR-041, amended 2026-12-15).
	Pn string
}

// AuthEvent is the tracker's sign-in event: setAuthId sends one on each
// authed app load (web-tracker README), so "signed in" is "had one".
const AuthEvent = "auth"

// PageEvents are the event names that count as a page read.
var PageEvents = []string{"pageview", "session_start"}

// EventCondition is one condition of a segment.
//
//	came_from  values: source labels ("Google", "Direct", or a host)
//	pages      n: at least n page reads; pattern: "" (any page), "/x" or "/x/*"
//	event      name, n: at least n times; props: "where" filters
//	           (PropFilter, all must pass); prop + values: the single
//	           "is one of" filter of segments saved before props
//	attr       field: "device", "country", "language" or "plan"; values
//	signed_in  n: at least n sign-ins (auth events) (ADR-041)
//	sequence   steps: 2 or 3 steps in this order; window: "", 1h, 1d, 7d,
//	           30d from the first step to the last; scope: "" (the
//	           visitor's events) or "session" (all steps in one session)
type EventCondition struct {
	Kind    string       `json:"kind"`
	Not     bool         `json:"not,omitempty"`
	Values  []string     `json:"values,omitempty"`
	N       int          `json:"n,omitempty"`
	Pattern string       `json:"pattern,omitempty"`
	Name    string       `json:"name,omitempty"`
	Prop    string       `json:"prop,omitempty"`
	Props   []PropFilter `json:"props,omitempty"`
	// Split: a property key whose values split this condition's row (C).
	Split  string    `json:"split,omitempty"`
	Field  string    `json:"field,omitempty"`
	Steps  []SeqStep `json:"steps,omitempty"`
	Window string    `json:"window,omitempty"`
	Scope  string    `json:"scope,omitempty"`
}

// EventSegment is one segment: all or any of its conditions.
//
// Within scopes the conditions in time: "" tests them over all of the
// visitor's events in the range; "session" needs one session in which
// they hold together; "1d", "7d" or "30d" tests them over the events up
// to that long after the visitor's first event in the range. The size,
// the chart and the breakdown still count the visitor's whole activity.
type EventSegment struct {
	Name       string           `json:"name,omitempty"`
	Match      string           `json:"match,omitempty"`
	Within     string           `json:"within,omitempty"`
	Conditions []EventCondition `json:"conditions"`
}

// WithinValues are the scopes a segment can take (EventSegment.Within).
var WithinValues = []string{"session", "1d", "7d", "30d"}

// withinSeconds is the length of a time window, 0 for none.
func withinSeconds(w string) int64 {
	switch w {
	case "1d":
		return 86400
	case "7d":
		return 7 * 86400
	case "30d":
		return 30 * 86400
	}
	return 0
}

// EventRequest is the body of a v2 query.
type EventRequest struct {
	// Days, when no start is given, is the number of days ending at the
	// end (default: the newest day of the data); 0 is DefaultDays.
	Days     int            `json:"days,omitempty"`
	Start    string         `json:"start,omitempty"`
	End      string         `json:"end,omitempty"`
	Scope    string         `json:"scope,omitempty"`
	Segments []EventSegment `json:"segments"`
	// Next asks for the conditions that could be added to the first
	// segment, each with the size it would leave (EventSize.Next).
	Next bool `json:"next,omitempty"`
	// Values asks for the values of one event's properties, each with the
	// size the first segment would have with it (EventSize.Values).
	Values *ValuesFor `json:"values,omitempty"`
	// Members asks for the member list of the first segment (scope
	// people only, ADR-042): EventSize.Members.
	Members bool `json:"members,omitempty"`
	// MembersSort orders the member list: "visits" (the default),
	// "last_visit" or a column of the user store; a "-" in front sorts
	// from the largest down. An unknown key sorts by visits.
	MembersSort string `json:"members_sort,omitempty"`
	// MembersPage is the page of the member list, from 0, of
	// MembersLimit rows (default MembersPageSize, at most MaxMembers).
	MembersPage  int `json:"members_page,omitempty"`
	MembersLimit int `json:"members_limit,omitempty"`
	// AllMembers lifts the member list's caps (MaxMembers,
	// MaxMembersBytes): the CLI, which has no response limit. Never from
	// a request body.
	AllMembers bool `json:"-"`
}

// Scopes are the units a request can count.
var Scopes = []string{"visitors", "sessions", "people"}

// EventSize is the size of all units, or of one segment.
type EventSize struct {
	Visitors int    `json:"visitors"`
	Sessions int    `json:"sessions"`
	Daily    []Day  `json:"daily"`
	Error    string `json:"error,omitempty"`
	// NoVisit: in scope people, the users of the app's user store that
	// match and have no event in the range (ADR-041). They are not in
	// Visitors: people in a range are the people with an event in it.
	NoVisit int `json:"no_visit,omitempty"`
	// Top is what the units of a segment did (segments only).
	Top *EventTop `json:"top,omitempty"`
	// Steps is the size after each condition (a sequence gives one row
	// per step), and each one alone (segments only).
	Steps []EventStep `json:"steps,omitempty"`
	// Next are the conditions that could be added, with the size each
	// leaves, largest first (the first segment, when the request asks).
	Next []EventCandidate `json:"next,omitempty"`
	// Values: the drill into one event's property values (first
	// segment, when the request asks).
	Values *EventValues `json:"values,omitempty"`
	// Members: the known users of the first segment (scope people, when
	// the request asks, ADR-042).
	Members *EventMembers `json:"members,omitempty"`
}

// EventTop is a segment's breakdown: visitors per landing page (the
// first page of a session, grouped as PagePattern), per source, per
// event and per browser language, the top topBreakdown of each.
type EventTop struct {
	Landing   []EventChoice `json:"landing"`
	Sources   []EventChoice `json:"sources"`
	Events    []EventChoice `json:"events"`
	Languages []EventChoice `json:"languages"`
}

// topBreakdown is how many values of each breakdown a segment carries.
const topBreakdown = 20

// EventChoice is one value a condition can take, with its visitors.
type EventChoice struct {
	Value    string `json:"value"`
	Visitors int    `json:"visitors"`
}

// EventName is an event with its visitors and its properties' values.
type EventName struct {
	EventChoice
	Props map[string][]EventChoice `json:"props,omitempty"`
}

// EventChoices are the values the page offers, from the range.
type EventChoices struct {
	Sources   []EventChoice `json:"sources"`
	Pages     []EventChoice `json:"pages"`
	Events    []EventName   `json:"events"`
	Countries []EventChoice `json:"countries"`
	Devices   []EventChoice `json:"devices"`
	Languages []EventChoice `json:"languages"`
	// Plans: people per plan, from the app's user store (ADR-041); empty
	// for a source with no users.
	Plans []EventChoice `json:"plans"`
}

// EventResult answers an EventRequest.
type EventResult struct {
	Range    Range        `json:"range"`
	Scope    string       `json:"scope"`
	Total    EventSize    `json:"total"`
	Segments []EventSize  `json:"segments"`
	Choices  EventChoices `json:"choices"`
	// SignInStart, in scope people: the day of the first sign-in (an
	// auth event of a person) in the data, "" when it has none. When it
	// is after the range's start, an account with no visit was not seen
	// signed in since that day; before it, the data cannot tell whether
	// the account came (ADR-042, amended 2026-12-18).
	SignInStart string `json:"sign_in_start,omitempty"`
}

// EventDataset is a source's events, sorted by time, ready to evaluate.
type EventDataset struct {
	events []Event
	min    string
	max    string
	pvSess map[string]bool // sessions with a pageview event
	domain string
	loc    *time.Location
	// users: the app's own users (keyed id -> plan), ADR-041. In scope
	// people every one of them is a unit, events or not.
	users map[string]string
	// userCols, userFields: the user store's other columns and each
	// keyed user's values in them, for the member list (ADR-042).
	userCols   []string
	userFields map[string][]string
	// signInStart: the day of the first auth event of a person, "" when
	// there is none.
	signInStart string
}

// SetUsers gives the dataset the app's users: keyed user id -> plan.
func (ds *EventDataset) SetUsers(users map[string]string) { ds.users = users }

// HasPlans reports whether a user of the store has a plan.
func (ds *EventDataset) HasPlans() bool {
	for _, p := range ds.users {
		if p != "" {
			return true
		}
	}
	return false
}

// HasPeople reports whether the dataset knows signed-in users: an event
// with a person, or a user store.
func (ds *EventDataset) HasPeople() bool {
	if len(ds.users) > 0 {
		return true
	}
	for i := range ds.events {
		if ds.events[i].Pn != "" {
			return true
		}
	}
	return false
}

// NewEventDataset sorts the events and notes the range of the data.
// domain is the site itself: a referrer of the same site is no source.
// loc is the zone days are counted in (the workspace's time zone, as
// on its dashboards); nil is UTC.
func NewEventDataset(evs []Event, domain string, loc *time.Location) *EventDataset {
	if loc == nil {
		loc = time.UTC
	}
	sort.SliceStable(evs, func(i, j int) bool { return evs[i].T < evs[j].T })
	ds := &EventDataset{events: evs, domain: strings.TrimPrefix(strings.ToLower(domain), "www."), loc: loc, pvSess: map[string]bool{}}
	if len(evs) > 0 {
		ds.min, ds.max = ds.dayOf(evs[0].T), ds.dayOf(evs[len(evs)-1].T)
	}
	for _, e := range evs {
		if e.E == "pageview" {
			ds.pvSess[e.S] = true
		}
		if e.E == AuthEvent && e.Pn != "" && ds.signInStart == "" {
			ds.signInStart = ds.dayOf(e.T)
		}
	}
	return ds
}

// isPage reports whether e is a page read: a pageview, or a session_start
// in a session with no pageview (a tracker that sends one per page load,
// or the time before a site moved to pageview events).
func (ds *EventDataset) isPage(e *Event) bool {
	return e.E == "pageview" || (e.E == "session_start" && !ds.pvSess[e.S])
}

// Len is the number of events.
func (ds *EventDataset) Len() int { return len(ds.events) }

func (ds *EventDataset) dayOf(t int64) string {
	return time.Unix(t, 0).In(ds.loc).Format("2006-01-02")
}

// ValidateEventRequest checks a request before it is evaluated.
func ValidateEventRequest(req EventRequest) error {
	if req.Days < 0 || req.Days > MaxEventDays {
		return fmt.Errorf("days must be 0 to %d", MaxEventDays)
	}
	if req.Scope != "" && !contains(Scopes, req.Scope) {
		return fmt.Errorf("scope %q: use visitors, sessions or people", req.Scope)
	}
	if req.Values != nil && len(req.Values.Name) > MaxValueLen {
		return fmt.Errorf("a value is longer than %d characters", MaxValueLen)
	}
	if req.Members && req.Scope != "people" {
		return fmt.Errorf("members: only in scope people")
	}
	if req.MembersPage < 0 || req.MembersLimit < 0 || req.MembersLimit > MaxMembers {
		return fmt.Errorf("members_page must be 0 or more, members_limit 0 to %d", MaxMembers)
	}
	if len(req.MembersSort) > MaxValueLen {
		return fmt.Errorf("members_sort is longer than %d characters", MaxValueLen)
	}
	if len(req.Segments) > MaxEventSegments {
		return fmt.Errorf("at most %d segments", MaxEventSegments)
	}
	if regexFilters(req) > MaxRegexFilters {
		return fmt.Errorf("at most %d \"matches regex\" filter in one request", MaxRegexFilters)
	}
	values, conds := 0, 0
	for i, s := range req.Segments {
		if !validMatch(s.Match) {
			return fmt.Errorf("segment %d: match %q: use all or any", i+1, s.Match)
		}
		if s.Within != "" && !contains(WithinValues, s.Within) {
			return fmt.Errorf("segment %d: within %q: use session, 1d, 7d or 30d", i+1, s.Within)
		}
		if conds += len(s.Conditions); conds > MaxEventConditions {
			return fmt.Errorf("at most %d conditions in all segments together", MaxEventConditions)
		}
		if err := validateSplit(s); err != nil {
			return fmt.Errorf("segment %d: %w", i+1, err)
		}
		for j, c := range s.Conditions {
			if err := c.validate(); err != nil {
				return fmt.Errorf("segment %d, condition %d: %w", i+1, j+1, err)
			}
			values += len(c.Values)
			for _, f := range c.Props {
				values += len(f.Values)
			}
			for _, st := range c.Steps {
				values += len(st.Values)
				for _, f := range st.Props {
					values += len(f.Values)
				}
			}
		}
	}
	if values > MaxRequestValues {
		return fmt.Errorf("the segments hold %d values; at most %d per request", values, MaxRequestValues)
	}
	return nil
}

func (c EventCondition) validate() error {
	if len(c.Values) > MaxValues {
		return fmt.Errorf("at most %d values", MaxValues)
	}
	for _, v := range append(append([]string{}, c.Values...), c.Pattern, c.Name, c.Prop) {
		if len(v) > MaxValueLen {
			return fmt.Errorf("a value is longer than %d characters", MaxValueLen)
		}
	}
	if c.N < 0 || c.N > MaxEventCount {
		return fmt.Errorf("n must be 0 to %d", MaxEventCount)
	}
	switch c.Kind {
	case "came_from":
		if len(c.Values) == 0 {
			return fmt.Errorf("came_from needs a value")
		}
	case "pages":
		if c.Pattern != "" && !strings.HasPrefix(c.Pattern, "/") {
			return fmt.Errorf("pattern %q must start with /", c.Pattern)
		}
	case "event":
		if c.Name == "" {
			return fmt.Errorf("event needs a name")
		}
		if err := validateProps(c.Prop, c.Values, c.Props); err != nil {
			return err
		}
	case "sequence":
		return c.validateSequence()
	case "signed_in":
	case "attr":
		if !IsAttrField(c.Field) && c.Field != PlanField {
			return fmt.Errorf("attr field %q: use device, country, language or plan", c.Field)
		}
		if len(c.Values) == 0 {
			return fmt.Errorf("attr needs a value")
		}
	default:
		return fmt.Errorf("unknown kind %q", c.Kind)
	}
	return nil
}

// AttrFields are the built-in visitor properties an attr condition can
// name: what the pipeline gives every row, with no site code.
var AttrFields = []string{"device", "country", "language"}

// PlanField is the attr field of a person's plan, from the app's user
// store (dim_user, ADR-041), not from the events.
const PlanField = "plan"

// IsAttrField reports whether f is one of AttrFields.
func IsAttrField(f string) bool { return contains(AttrFields, f) }

// Attr is the value of a built-in visitor property of e.
func (e *Event) Attr(field string) string {
	switch field {
	case "device":
		return e.Device
	case "country":
		return e.Country
	case "language":
		return e.Lang
	}
	return ""
}

// SourceLabel names where a session came from, by its referrer host.
func SourceLabel(host string) string {
	h := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(host)), "www.")
	if h == "" {
		return "Direct"
	}
	known := []struct{ label, part string }{
		{"Google", "google."}, {"Bing", "bing."}, {"DuckDuckGo", "duckduckgo."},
		{"Yahoo", "yahoo."}, {"Ecosia", "ecosia."}, {"Facebook", "facebook."},
		{"Instagram", "instagram."}, {"LinkedIn", "linkedin."}, {"Reddit", "reddit."},
		{"ChatGPT", "chatgpt."}, {"Perplexity", "perplexity."}, {"GitHub", "github."},
	}
	for _, k := range known {
		if strings.HasPrefix(h, k.part) || strings.Contains(h, "."+k.part) {
			return k.label
		}
	}
	return h
}

// unit is one visitor (or session) with its events in the range.
type unit struct {
	key      string
	visitor  string
	sessions map[string]bool
	days     map[string]bool
	evs      []int
	source   string // the source of its first session in the range
}

// noVisit reports whether u is a user of the store with no event in the
// range (scope people). Such a unit can match a segment ("paid, not
// signed in"), but it is no person of the range: the counts leave it
// out and count it apart, as NoVisit.
func (u *unit) noVisit() bool { return len(u.evs) == 0 }

// Evaluate answers req.
func (ds *EventDataset) Evaluate(ctx context.Context, req EventRequest) (*EventResult, error) {
	if err := ValidateEventRequest(req); err != nil {
		return nil, err
	}
	req = compileRequest(req)
	start, end, err := ds.rangeOf(req.Start, req.End, req.Days)
	if err != nil {
		return nil, err
	}
	scope := req.Scope
	if scope == "" {
		scope = "visitors"
	}
	days := dayList(start, end)

	// The session's source: the first referrer host in it that is not the
	// site itself. Over all events of the session, so a session that
	// starts before the range keeps its source.
	sessSource := map[string]string{}
	for _, e := range ds.events {
		if _, ok := sessSource[e.S]; ok {
			continue
		}
		h := strings.TrimPrefix(strings.ToLower(e.Host), "www.")
		if h != "" && h != ds.domain && !strings.HasSuffix(h, "."+ds.domain) {
			sessSource[e.S] = SourceLabel(h)
		}
	}

	units := map[string]*unit{}
	var order []*unit
	// firstDay: the day each visitor (each person, in scope people) is
	// first seen in the range: new on that day, returning on any later one.
	firstDay := map[string]string{}
	for i, e := range ds.events {
		d := ds.dayOf(e.T)
		if d < start || d > end {
			continue
		}
		who := e.V
		if scope == "people" {
			// A person is a known user: an event with no user is a
			// browser that never signed in, a visitor and no person
			// (ADR-041, amended 2026-12-15).
			if e.Pn == "" {
				continue
			}
			who = e.Pn
		}
		if _, ok := firstDay[who]; !ok {
			firstDay[who] = d
		}
		key := who
		if scope == "sessions" {
			key = e.S
		}
		u := units[key]
		if u == nil {
			u = &unit{key: key, visitor: who, sessions: map[string]bool{}, days: map[string]bool{}}
			units[key] = u
			order = append(order, u)
		}
		u.evs = append(u.evs, i)
		u.days[d] = true
		if len(u.sessions) == 0 {
			// Events are in time order: this is the unit's first session.
			src, ok := sessSource[e.S]
			if !ok {
				src = "Direct"
			}
			u.source = src
		}
		u.sessions[e.S] = true
	}
	if scope == "people" {
		// Every user of the app's user store is a unit, also one with no
		// events in the range: "paid, not signed in for 30 days" is about
		// exactly those (ADR-041). Such a unit is counted apart, as
		// NoVisit, never as a person: people in a range are the people
		// with an event in it, as visitors are. Only a browser shared by
		// two or more users gives more people than visitors.
		ids := make([]string, 0, len(ds.users))
		for id := range ds.users {
			if units[id] == nil {
				ids = append(ids, id)
			}
		}
		sort.Strings(ids)
		for _, id := range ids {
			u := &unit{key: id, visitor: id, sessions: map[string]bool{}, days: map[string]bool{}}
			units[id] = u
			order = append(order, u)
		}
	}

	res := &EventResult{
		Range: Range{Start: start, End: end, Min: ds.min, Max: ds.max},
		Scope: scope,
		Total: ds.size(order, days, firstDay),
	}
	if scope == "people" {
		res.SignInStart = ds.signInStart
	}
	for _, seg := range req.Segments {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var in []*unit
		for _, u := range order {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if ds.matchesWithin(u, seg, sessSource) {
				in = append(in, u)
			}
		}
		sz := ds.size(in, days, firstDay)
		sz.Top = ds.top(in, sessSource)
		// Each phase checks ctx at every unit and stops early; its partial
		// answer is dropped here.
		sz.Steps = ds.steps(ctx, order, seg, sessSource)
		if req.Next && len(res.Segments) == 0 {
			sz.Next = ds.next(ctx, order, in, seg, sessSource)
		}
		if req.Members && len(res.Segments) == 0 {
			sz.Members = ds.members(in, end, req)
		}
		if req.Values != nil && req.Values.Name != "" && len(res.Segments) == 0 {
			sz.Values = ds.values(ctx, order, in, seg, sessSource, req.Values.Name)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		res.Segments = append(res.Segments, sz)
	}
	res.Choices = ds.choices(order)
	return res, nil
}

func (ds *EventDataset) rangeOf(start, end string, days int) (string, string, error) {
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
		if days <= 0 {
			days = DefaultDays
		}
		start = e.AddDate(0, 0, -(days - 1)).Format("2006-01-02")
	}
	if start > end {
		return "", "", fmt.Errorf("start %s is after end %s", start, end)
	}
	if len(dayList(start, end)) > MaxEventDays {
		return "", "", fmt.Errorf("the range is longer than %d days", MaxEventDays)
	}
	return start, end, nil
}

func (ds *EventDataset) size(us []*unit, days []string, firstDay map[string]string) EventSize {
	vis := map[string]bool{}
	sess := 0
	perDay := map[string]int{}
	newDay := map[string]int{}
	noVisit := 0
	for _, u := range us {
		if u.noVisit() {
			noVisit++
			continue
		}
		vis[u.visitor] = true
		sess += len(u.sessions)
		for d := range u.days {
			perDay[d]++
			if firstDay[u.visitor] == d {
				newDay[d]++
			}
		}
	}
	out := EventSize{Visitors: len(vis), Sessions: sess, NoVisit: noVisit, Daily: make([]Day, 0, len(days))}
	for _, d := range days {
		// Daily counts units active that day: visitors, or sessions.
		out.Daily = append(out.Daily, Day{Day: d, Visitors: perDay[d], New: newDay[d]})
	}
	return out
}

// top is the breakdown of a segment's units, by visitor.
func (ds *EventDataset) top(us []*unit, sessSource map[string]string) *EventTop {
	landing, sources, events, langs := map[string]map[string]bool{}, map[string]map[string]bool{}, map[string]map[string]bool{}, map[string]map[string]bool{}
	add := func(t map[string]map[string]bool, v, vis string) {
		if v == "" {
			return
		}
		if t[v] == nil {
			t[v] = map[string]bool{}
		}
		t[v][vis] = true
	}
	for _, u := range us {
		seen := map[string]bool{}
		for _, i := range u.evs {
			e := &ds.events[i]
			add(langs, e.Lang, u.visitor)
			if !seen[e.S] {
				seen[e.S] = true
				src, ok := sessSource[e.S]
				if !ok {
					src = "Direct"
				}
				add(sources, src, u.visitor)
			}
			if ds.isPage(e) {
				if !seen["page "+e.S] && e.P != "" {
					seen["page "+e.S] = true
					add(landing, PagePattern(e.P), u.visitor)
				}
				continue
			}
			if e.E != "session_start" && e.E != "pageview" {
				add(events, e.E, u.visitor)
			}
		}
	}
	list := func(t map[string]map[string]bool) []EventChoice {
		out := make([]EventChoice, 0, len(t))
		for v, s := range t {
			out = append(out, EventChoice{Value: v, Visitors: len(s)})
		}
		sort.Slice(out, func(i, j int) bool {
			if out[i].Visitors != out[j].Visitors {
				return out[i].Visitors > out[j].Visitors
			}
			return out[i].Value < out[j].Value
		})
		if len(out) > topBreakdown {
			out = out[:topBreakdown]
		}
		return out
	}
	return &EventTop{Landing: list(landing), Sources: list(sources), Events: list(events), Languages: list(langs)}
}

// matchesWithin tests seg on the part of u that its Within names: any
// one session of u, or the events up to the window after u's first one.
func (ds *EventDataset) matchesWithin(u *unit, seg EventSegment, sessSource map[string]string) bool {
	if len(seg.Conditions) == 0 {
		return true
	}
	switch {
	case seg.Within == "session":
		var order []string
		bySess := map[string][]int{}
		for _, i := range u.evs {
			s := ds.events[i].S
			if _, ok := bySess[s]; !ok {
				order = append(order, s)
			}
			bySess[s] = append(bySess[s], i)
		}
		for _, s := range order {
			src, ok := sessSource[s]
			if !ok {
				src = "Direct"
			}
			part := &unit{key: s, visitor: u.visitor, evs: bySess[s], source: src}
			if ds.matches(part, seg) {
				return true
			}
		}
		return false
	case withinSeconds(seg.Within) > 0:
		if len(u.evs) == 0 {
			return ds.matches(u, seg)
		}
		until := ds.events[u.evs[0]].T + withinSeconds(seg.Within)
		part := &unit{key: u.key, visitor: u.visitor, source: u.source}
		for _, i := range u.evs {
			if ds.events[i].T >= until {
				break
			}
			part.evs = append(part.evs, i)
		}
		return ds.matches(part, seg)
	}
	return ds.matches(u, seg)
}

func (ds *EventDataset) matches(u *unit, seg EventSegment) bool {
	if len(seg.Conditions) == 0 {
		return true
	}
	anyOf := seg.Match == "any"
	for _, c := range seg.Conditions {
		ok := ds.test(u, c)
		if c.Not {
			ok = !ok
		}
		if anyOf && ok {
			return true
		}
		if !anyOf && !ok {
			return false
		}
	}
	return !anyOf
}

func atLeast(n int) int {
	if n < 1 {
		return 1
	}
	return n
}

func (ds *EventDataset) test(u *unit, c EventCondition) bool {
	switch c.Kind {
	case "came_from":
		for _, v := range c.Values {
			if u.source == v {
				return true
			}
		}
		return false
	case "pages":
		need, have := atLeast(c.N), 0
		for _, i := range u.evs {
			e := &ds.events[i]
			if ds.isPage(e) && PathMatches(c.Pattern, e.P) {
				if have++; have >= need {
					return true
				}
			}
		}
		return false
	case "event":
		need, have := atLeast(c.N), 0
		for _, i := range u.evs {
			e := &ds.events[i]
			if e.E != c.Name {
				continue
			}
			if !propsPass(filtersOf(c.Prop, c.Values, c.Props), e.Props) {
				continue
			}
			if have++; have >= need {
				return true
			}
		}
		return false
	case "sequence":
		return len(c.Steps) > 0 && ds.seqReached(u.evs, c.Steps, windowSeconds(c.Window), c.Scope == "session") >= len(c.Steps)
	case "signed_in":
		need, have := atLeast(c.N), 0
		for _, i := range u.evs {
			if ds.events[i].E == AuthEvent {
				if have++; have >= need {
					return true
				}
			}
		}
		return false
	case "attr":
		if c.Field == PlanField {
			return contains(c.Values, ds.planOf(u))
		}
		for _, i := range u.evs {
			if contains(c.Values, ds.events[i].Attr(c.Field)) {
				return true
			}
		}
		return false
	}
	return false
}

// planOf is the plan of u's person in the app's user store, "" for none.
// In scope people u.visitor is the person; otherwise it is the plan of
// the first event's user that has one.
func (ds *EventDataset) planOf(u *unit) string {
	if len(ds.users) == 0 {
		return ""
	}
	if p, ok := ds.users[u.visitor]; ok {
		return p
	}
	for _, i := range u.evs {
		if p, ok := ds.users[ds.events[i].Pn]; ok && ds.events[i].Pn != "" {
			return p
		}
	}
	return ""
}

func contains(list []string, v string) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

// PathMatches reports whether path p matches pattern: "" matches every
// page, "/x/*" every page under /x/ (and /x itself), anything else only
// that path.
func PathMatches(pattern, p string) bool {
	if pattern == "" {
		return true
	}
	if base, ok := strings.CutSuffix(pattern, "*"); ok {
		return strings.HasPrefix(p, base) || p == strings.TrimSuffix(base, "/")
	}
	return p == pattern
}

// PagePattern is the pattern the page offers for a path: its first
// directory with "/*", or the path itself at the top level.
func PagePattern(p string) string {
	rest := strings.TrimPrefix(p, "/")
	if i := strings.Index(rest, "/"); i >= 0 {
		return "/" + rest[:i] + "/*"
	}
	return p
}

func (ds *EventDataset) choices(us []*unit) EventChoices {
	type tally map[string]map[string]bool // value -> visitors
	add := func(t tally, v, vis string) {
		if v == "" {
			return
		}
		if t[v] == nil {
			t[v] = map[string]bool{}
		}
		t[v][vis] = true
	}
	src, pages, evs, ctry, dev, lang, plans := tally{}, tally{}, tally{}, tally{}, tally{}, tally{}, tally{}
	props := map[string]map[string]tally{} // event -> prop -> value
	for _, u := range us {
		if u.noVisit() {
			// Its plan stays a choice, with the people in the range.
			if p := ds.planOf(u); p != "" && plans[p] == nil {
				plans[p] = map[string]bool{}
			}
			continue
		}
		add(src, u.source, u.visitor)
		add(plans, ds.planOf(u), u.visitor)
		for _, i := range u.evs {
			e := &ds.events[i]
			if ds.isPage(e) && e.P != "" {
				add(pages, PagePattern(e.P), u.visitor)
			}
			if !ds.isPage(e) && e.E != "session_start" && e.E != "pageview" {
				add(evs, e.E, u.visitor)
				for k, v := range e.Props {
					if props[e.E] == nil {
						props[e.E] = map[string]tally{}
					}
					if props[e.E][k] == nil {
						props[e.E][k] = tally{}
					}
					add(props[e.E][k], v, u.visitor)
				}
			}
			add(ctry, e.Country, u.visitor)
			add(dev, e.Device, u.visitor)
			add(lang, e.Lang, u.visitor)
		}
	}
	topN := func(t tally, n int) []EventChoice {
		out := make([]EventChoice, 0, len(t))
		for v, s := range t {
			out = append(out, EventChoice{Value: v, Visitors: len(s)})
		}
		sort.Slice(out, func(i, j int) bool {
			if out[i].Visitors != out[j].Visitors {
				return out[i].Visitors > out[j].Visitors
			}
			return out[i].Value < out[j].Value
		})
		if len(out) > n {
			out = out[:n]
		}
		return out
	}
	top := func(t tally) []EventChoice { return topN(t, topEventValues) }
	c := EventChoices{Sources: top(src), Pages: top(pages), Countries: top(ctry), Devices: top(dev), Languages: top(lang), Plans: top(plans), Events: []EventName{}}
	for _, ch := range topN(evs, topEventNames) {
		n := EventName{EventChoice: ch}
		if p := props[ch.Value]; len(p) > 0 {
			n.Props = map[string][]EventChoice{}
			for k, t := range p {
				n.Props[k] = top(t)
			}
		}
		c.Events = append(c.Events, n)
	}
	return c
}

// EventColumns are the columns an events extract has, in this order.
// l, the browser language, came after q (ADR-040): a row from before it
// has ten columns and no language. pn, the person (ADR-041), came last.
var EventColumns = []string{"d", "v", "s", "t", "e", "p", "h", "c", "dv", "q", "l", "pn"}

// MinEventColumns is the length of a row from before the l column.
const MinEventColumns = 10

// ParseEventRow turns one extract row (EventColumns, as strings) into an
// Event. ok is false for a row without a visitor, session or time.
func ParseEventRow(r []string) (Event, string, bool) {
	if len(r) < MinEventColumns {
		return Event{}, "", false
	}
	t, err := strconv.ParseInt(strings.TrimSpace(r[3]), 10, 64)
	if err != nil || r[1] == "" || r[2] == "" {
		return Event{}, "", false
	}
	e := Event{V: r[1], S: r[2], T: t, E: r[4], P: r[5], Host: r[6], Country: r[7], Device: r[8]}
	if len(r) > 10 {
		e.Lang = r[10]
	}
	if len(r) > 11 {
		e.Pn = r[11]
	}
	return e, r[0], true
}
