package service

// Event sources for the segment builder (ADR-038, slice 1). A Ready table
// is a table of the standard tracker pipelines, found by its name:
// fact_events (monorepo web-traffic, ecarbrowser-traffic) or events_typed
// (the clavesa.dev site). Its events are read with fixed SQL (no value
// from a request), one source per site, and the extract rules are applied
// here in Go before anything leaves the Mac:
//
//   - visitor and session ids: HMAC-SHA256 with the per-workspace secret,
//     which stays on the Mac (~/.config/clavesa/segment-keys/<workspace>)
//   - referrer: the host only
//   - page: the path only, no query string or fragment
//   - properties: only the keys of clavesa.json segments.props_allow
//   - no IP and no user agent: the SQL never selects them
//
// A local-warehouse workspace publishes the extracts in its snapshot; the
// hosted Lambda reads them from there (WithEventExtracts) and runs no SQL.

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/vesahyp/clavesa/internal/segments"
	"github.com/vesahyp/clavesa/internal/workspace"
)

// EventExtractDays is how far back an extract reaches.
const EventExtractDays = 90

// EventExtractRows caps the events of one Ready table (newest kept).
const EventExtractRows = 200_000

// EventExtract is one source's events, with the extract rules applied.
// Rows are segments.EventColumns, as strings, newest first. In JSON the
// rows are packed (packedExtract): one extract of 20,000 events is about
// 0.5 MB, where plain string rows were 2.7 MB.
type EventExtract struct {
	Key       string
	Title     string
	Table     string
	Domain    string
	Truncated bool
	// NoSession: the table has no session column (a mapped table with no
	// Session role), so a session is one visitor's day and a segment
	// cannot be scoped to "the same session".
	NoSession bool
	Rows      [][]string
}

// packedExtract is EventExtract in JSON. Dict holds each distinct string
// once ("" first); a row is [v, s, t, e, p, h, c, dv, q], where t is the
// time in seconds as the difference from the row before (the first row:
// the time itself) and every other value is its index in Dict. The
// domain column is Domain.
type packedExtract struct {
	Key       string          `json:"key"`
	Title     string          `json:"title"`
	Table     string          `json:"table"`
	Domain    string          `json:"domain"`
	Truncated bool            `json:"truncated,omitempty"`
	NoSession bool            `json:"no_session,omitempty"`
	Dict      []string        `json:"dict"`
	Rows      json.RawMessage `json:"rows"`
}

// MarshalJSON packs the rows.
func (x EventExtract) MarshalJSON() ([]byte, error) {
	idx := map[string]int{"": 0}
	dict := []string{""}
	id := func(v string) int {
		i, ok := idx[v]
		if !ok {
			i = len(dict)
			idx[v] = i
			dict = append(dict, v)
		}
		return i
	}
	var buf bytes.Buffer
	buf.WriteByte('[')
	var prev int64
	n := 0
	for _, r := range x.Rows {
		if len(r) < len(segments.EventColumns) {
			continue
		}
		t, err := strconv.ParseInt(r[3], 10, 64)
		if err != nil {
			continue
		}
		if n > 0 {
			buf.WriteByte(',')
		}
		fmt.Fprintf(&buf, "[%d,%d,%d,%d,%d,%d,%d,%d,%d]", id(r[1]), id(r[2]), t-prev, id(r[4]), id(r[5]), id(r[6]), id(r[7]), id(r[8]), id(r[9]))
		prev = t
		n++
	}
	buf.WriteByte(']')
	return json.Marshal(packedExtract{Key: x.Key, Title: x.Title, Table: x.Table, Domain: x.Domain, Truncated: x.Truncated, NoSession: x.NoSession, Dict: dict, Rows: buf.Bytes()})
}

// UnmarshalJSON reads the packed rows.
func (x *EventExtract) UnmarshalJSON(b []byte) error {
	var p packedExtract
	if err := json.Unmarshal(b, &p); err != nil {
		return err
	}
	*x = EventExtract{Key: p.Key, Title: p.Title, Table: p.Table, Domain: p.Domain, Truncated: p.Truncated, NoSession: p.NoSession}
	if len(p.Rows) == 0 {
		return nil
	}
	var rows [][9]int64
	if err := json.Unmarshal(p.Rows, &rows); err != nil {
		return fmt.Errorf("event extract %s: %w", p.Key, err)
	}
	str := func(i int64) (string, bool) {
		if i < 0 || i >= int64(len(p.Dict)) {
			return "", false
		}
		return p.Dict[i], true
	}
	x.Rows = make([][]string, 0, len(rows))
	var t int64
	for _, r := range rows {
		t += r[2]
		row := []string{p.Domain, "", "", strconv.FormatInt(t, 10), "", "", "", "", "", ""}
		ok := true
		for j, col := range []int{1, 2, -1, 4, 5, 6, 7, 8, 9} {
			if col < 0 {
				continue
			}
			v, good := str(r[j])
			ok = ok && good
			row[col] = v
		}
		if ok {
			x.Rows = append(x.Rows, row)
		}
	}
	return nil
}

// EventSource is a source as GET /segments/sources lists it.
type EventSource struct {
	Slug  string `json:"slug"`
	Title string `json:"title"`
	Kind  string `json:"kind"`
	Table string `json:"table"`
	// Sessions: the source has a session column, so a segment can be
	// scoped to the same session.
	Sessions bool `json:"sessions"`
}

// EventExtractsFunc returns the extracts of the workspace.
type EventExtractsFunc func(ctx context.Context) ([]EventExtract, error)

// WithEventExtracts sets where the extracts come from (the hosted
// Lambda: the published snapshot).
func (s *Service) WithEventExtracts(fn EventExtractsFunc) *Service {
	s.evExtracts = fn
	return s
}

type eventCache struct {
	mu   sync.Mutex
	load sync.Mutex
	at   time.Time
	list []EventExtract
	ds   map[string]*segments.EventDataset
}

// The noise the extract leaves out: impressions, web vitals and the
// tracker's own housekeeping. No condition kind uses them.
var noiseEvents = []string{"view", "displayed", "lcp", "cls", "inp", "fid", "ttfb", "scroll", "blur", "session_end", "error", "tracker_error"}

func noiseList() string {
	q := make([]string, len(noiseEvents))
	for i, e := range noiseEvents {
		q[i] = "'" + e + "'"
	}
	return strings.Join(q, ", ")
}

var safeName = regexp.MustCompile(`^[A-Za-z0-9_]+$`)

// readyExtractSQL is the fixed SQL of a Ready table, or "" when the table
// is not one. withProps: fact_events with its props column.
func readyExtractSQL(database, table string, withProps bool) string {
	if !safeName.MatchString(database) || !safeName.MatchString(table) {
		return ""
	}
	fq := database + "." + table
	since := fmt.Sprintf("current_timestamp() - INTERVAL %d DAYS", EventExtractDays)
	// One more than the cap, so the runner marks the result truncated.
	limit := fmt.Sprintf("LIMIT %d", EventExtractRows+1)
	switch table {
	case "fact_events":
		q := "CAST(NULL AS STRING)"
		if withProps {
			q = "to_json(props)"
		}
		return "SELECT website_domain AS d, canonical_user_id AS v, session_id AS s,\n" +
			"  CAST(unix_timestamp(edge_time) AS BIGINT) AS t, event_type AS e, page_path AS p,\n" +
			"  session_referrer AS h, country AS c, device_type AS dv, " + q + " AS q\n" +
			"FROM " + fq + "\n" +
			"WHERE edge_time >= " + since + " AND event_type NOT IN (" + noiseList() + ")\n" +
			"ORDER BY t DESC\n" + limit
	case "events_typed":
		return "SELECT site AS d, coalesce(nullif(uid, ''), sid) AS v, sid AS s,\n" +
			"  CAST(unix_timestamp(event_ts_utc) AS BIGINT) AS t,\n" +
			"  CASE WHEN e = 'click' AND sel RLIKE '^[A-Za-z0-9_.-]+$' THEN sel ELSE e END AS e,\n" +
			"  path AS p, ref_host AS h, country AS c, device AS dv, CAST(NULL AS STRING) AS q\n" +
			"FROM " + fq + "\n" +
			"WHERE NOT is_bot AND sid IS NOT NULL AND sid <> '' AND event_ts_utc >= " + since + "\n" +
			"  AND e NOT IN (" + noiseList() + ")\n" +
			"ORDER BY t DESC\n" + limit
	}
	return ""
}

// segmentKey returns the workspace's secret for keyed ids, made on first
// use (32 random bytes, mode 0600). It never leaves the Mac.
func segmentKey(name string) ([]byte, error) {
	if !safeName.MatchString(strings.ReplaceAll(name, "-", "_")) {
		return nil, fmt.Errorf("workspace name %q", name)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return nil, err
	}
	dir := filepath.Join(home, ".config", "clavesa", "segment-keys")
	path := filepath.Join(dir, name)
	if b, err := os.ReadFile(path); err == nil {
		k, err := hex.DecodeString(strings.TrimSpace(string(b)))
		if err == nil && len(k) >= 32 {
			return k, nil
		}
		return nil, fmt.Errorf("%s: not a hex key of 32 bytes", path)
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	k := make([]byte, 32)
	if _, err := rand.Read(k); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	if err := os.WriteFile(path, []byte(hex.EncodeToString(k)+"\n"), 0o600); err != nil {
		return nil, err
	}
	return k, nil
}

func keyed(key []byte, id string) string {
	m := hmac.New(sha256.New, key)
	m.Write([]byte(id))
	return hex.EncodeToString(m.Sum(nil))[:20]
}

// hostOnly cuts a referrer to its host.
func hostOnly(h string) string {
	h = strings.ToLower(strings.TrimSpace(h))
	if h == "" {
		return ""
	}
	if !strings.Contains(h, "://") {
		h = "http://" + h
	}
	u, err := url.Parse(h)
	if err != nil {
		return ""
	}
	// Only a host name is kept: anything else (a percent-encoded URL, a
	// query string that lost its scheme) is no host and is dropped.
	host := u.Hostname()
	if !hostName.MatchString(host) {
		return ""
	}
	return host
}

var hostName = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)*$`)

// pathOnly cuts a page to its path. A path that arrives encoded whole
// ("%2Fyhteystiedot%2F", the monorepo web-traffic fact_events) is decoded
// first, so a page pattern matches it as on the site.
func pathOnly(p string) string {
	if len(p) >= 3 && strings.EqualFold(p[:3], "%2F") {
		if d, err := url.PathUnescape(p); err == nil {
			p = d
		}
	}
	if i := strings.IndexAny(p, "?#"); i >= 0 {
		p = p[:i]
	}
	return p
}

// allowedProps keeps the allow-listed keys of a JSON object of strings.
func allowedProps(raw string, allow map[string]bool) string {
	if raw == "" || len(allow) == 0 {
		return ""
	}
	var m map[string]any
	if json.Unmarshal([]byte(raw), &m) != nil {
		return ""
	}
	out := map[string]string{}
	for k, v := range m {
		if !allow[k] {
			continue
		}
		s, ok := v.(string)
		if !ok {
			s = fmt.Sprint(v)
		}
		if len(s) > segments.MaxValueLen {
			s = s[:segments.MaxValueLen]
		}
		out[k] = s
	}
	if len(out) == 0 {
		return ""
	}
	b, _ := json.Marshal(out)
	return string(b)
}

// sourceSlug is a source's key: table and site, slug-safe.
func sourceSlug(table, domain string) string {
	d := strings.Trim(regexp.MustCompile(`[^a-z0-9]+`).ReplaceAllString(strings.ToLower(domain), "-"), "-")
	if d == "" {
		d = "site"
	}
	return strings.ReplaceAll(table, "_", "-") + "-" + d
}

// BuildEventExtracts reads every Ready table of this workspace with its
// fixed SQL and applies the extract rules. Runs on the Mac only.
func (s *Service) BuildEventExtracts(ctx context.Context) ([]EventExtract, []string, error) {
	// The extract SQL and the segment key belong to the Mac (ADR-038
	// slice 1); a Lambda never builds an extract, whatever its wiring.
	if s.catalogSnapshotFn == nil || os.Getenv("AWS_LAMBDA_FUNCTION_NAME") != "" {
		return nil, nil, nil
	}
	m, err := workspace.Load(s.workspace)
	if err != nil || m == nil {
		return nil, nil, err
	}
	// Opt-in, like the snapshot itself (ADR-036): only a workspace with a
	// "segments" key in clavesa.json has event sources. A hosted UI from
	// before ADR-038 serves the snapshot's events to its viewers.
	if m.Segments == nil {
		// An admin may have chosen columns on the hosted UI, which said
		// "the Mac builds this data on its next run": say why it did not
		// (omatienoo-traffic, 2026-12-08).
		if maps, _ := s.buildMappings(ctx); len(maps) > 0 {
			return nil, []string{fmt.Sprintf(`segments: %d mapped table(s) not built: clavesa.json has no "segments" block (add "segments": {} to turn segments on)`, len(maps))}, nil
		}
		return nil, nil, nil
	}
	_, refs, err := s.catalogSnapshotFn(ctx)
	if err != nil {
		return nil, nil, err
	}
	allow := map[string]bool{}
	if m.Segments != nil {
		for _, k := range m.Segments.PropsAllow {
			allow[k] = true
		}
	}
	var notes []string
	var out []EventExtract
	var key []byte
	for _, t := range refs {
		if readyExtractSQL(t.Database, t.Table, false) == "" {
			continue
		}
		if key == nil {
			if key, err = segmentKey(m.Name); err != nil {
				return nil, nil, fmt.Errorf("the segment key: %w", err)
			}
		}
		sql := readyExtractSQL(t.Database, t.Table, true)
		res, err := s.Query(ctx, sql, QueryOptions{Dir: t.Dir, MaxRows: EventExtractRows})
		if err != nil && t.Table == "fact_events" {
			// fact_events without a props column.
			res, err = s.Query(ctx, readyExtractSQL(t.Database, t.Table, false), QueryOptions{Dir: t.Dir, MaxRows: EventExtractRows})
		}
		if err != nil {
			notes = append(notes, fmt.Sprintf("segments: %s.%s: %v", t.Database, t.Table, err))
			continue
		}
		out = append(out, splitBySite(key, t.Database+"."+t.Table, t.Table, res.Rows, res.Truncated, allow)...)
	}
	// Mapped tables (ADR-038 point 1): the columns an admin chose, with
	// the same extract rules. The mapping is checked against the table's
	// current columns at every build.
	maps, mnotes := s.buildMappings(ctx)
	notes = append(notes, mnotes...)
	if len(maps) > 0 {
		cat, err := s.segmentCatalog(ctx)
		if err != nil {
			notes = append(notes, "segments: the mapped tables: "+err.Error())
		}
		byFQ := map[string]catalogEntry{}
		for _, t := range cat {
			byFQ[t.Database+"."+t.Name] = t
		}
		dirOf := map[string]string{}
		for _, t := range refs {
			dirOf[t.Database+"."+t.Table] = t.Dir
		}
		for i, mp := range maps {
			// Each table is a Spark query: check the time before each,
			// so the snapshot's budget holds (drill_snapshot.go).
			if ctx.Err() != nil {
				left := make([]string, 0, len(maps)-i)
				for _, x := range maps[i:] {
					left = append(left, x.Table)
				}
				notes = append(notes, "segments: mapped tables left out, out of time: "+strings.Join(left, ", "))
				break
			}
			t, ok := byFQ[mp.Table]
			if !ok || s.systemDatabase(t.Database) {
				notes = append(notes, "segments: mapped table "+mp.Table+" is not in the workspace")
				continue
			}
			if st, _ := tableStatus(t); st != TableMap {
				notes = append(notes, "segments: mapped table "+mp.Table+" cannot be mapped now")
				continue
			}
			if err := validateMapping(mp, t); err != nil {
				notes = append(notes, "segments: mapped table "+mp.Table+": "+err.Error())
				continue
			}
			propsType := ""
			for _, c := range t.Columns {
				if c.Name == mp.Roles.Properties {
					propsType = c.Type
				}
			}
			sql := mappedExtractSQL(t.Database, t.Name, mp.Roles, propsType)
			if sql == "" {
				continue
			}
			if key == nil {
				if key, err = segmentKey(m.Name); err != nil {
					return nil, nil, fmt.Errorf("the segment key: %w", err)
				}
			}
			res, err := s.Query(ctx, sql, QueryOptions{Dir: dirOf[mp.Table], MaxRows: EventExtractRows})
			if err != nil {
				notes = append(notes, fmt.Sprintf("segments: %s: %v", mp.Table, err))
				continue
			}
			x := EventExtract{Key: mappedSourceKey(t.Name), Title: t.Name, Table: mp.Table, Truncated: res.Truncated, NoSession: mp.Roles.Session == ""}
			for _, r := range res.Rows {
				if row := mappedRow(key, r, allow); row != nil {
					x.Rows = append(x.Rows, row)
				}
			}
			out = append(out, x)
		}
	}
	return out, notes, nil
}

// eventSources returns the extracts and their parsed datasets, cached
// for SegmentCacheTTL.
func (s *Service) eventSources(ctx context.Context) ([]EventExtract, map[string]*segments.EventDataset, error) {
	l, d, _, err := s.eventSourcesAt(ctx)
	return l, d, err
}

// eventSourcesAt is eventSources with the time the cache was loaded.
func (s *Service) eventSourcesAt(ctx context.Context) ([]EventExtract, map[string]*segments.EventDataset, time.Time, error) {
	c := &s.evCache
	get := func() ([]EventExtract, map[string]*segments.EventDataset, time.Time, bool) {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.list, c.ds, c.at, c.ds != nil && time.Since(c.at) <= SegmentCacheTTL
	}
	if l, d, at, ok := get(); ok {
		return l, d, at, nil
	}
	c.load.Lock()
	defer c.load.Unlock()
	if l, d, at, ok := get(); ok {
		return l, d, at, nil
	}
	var list []EventExtract
	var err error
	if s.evExtracts != nil {
		list, err = s.evExtracts(ctx)
	} else {
		list, _, err = s.BuildEventExtracts(ctx)
	}
	if err != nil {
		return nil, nil, time.Time{}, err
	}
	_, loc := workspace.TimeZone(s.workspace)
	ds := map[string]*segments.EventDataset{}
	for _, x := range list {
		evs := make([]segments.Event, 0, len(x.Rows))
		for _, r := range x.Rows {
			e, _, ok := segments.ParseEventRow(r)
			if !ok {
				continue
			}
			if len(r) > 9 && r[9] != "" {
				_ = json.Unmarshal([]byte(r[9]), &e.Props)
			}
			evs = append(evs, e)
		}
		ds[x.Key] = segments.NewEventDataset(evs, x.Domain, loc)
	}
	// Only the extracts' names and flags are used after the parse: the
	// rows are dropped, so a Lambda keeps one copy of the events. A new
	// slice, since list may be the published snapshot's own.
	meta := make([]EventExtract, len(list))
	for i, x := range list {
		x.Rows = nil
		meta[i] = x
	}
	list = meta
	at := time.Now()
	c.mu.Lock()
	c.list, c.ds, c.at = list, ds, at
	c.mu.Unlock()
	return list, ds, at, nil
}

// EventSources lists the event sources (ADR-038).
func (s *Service) EventSources(ctx context.Context) ([]EventSource, error) {
	list, _, err := s.eventSources(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]EventSource, 0, len(list))
	for _, x := range list {
		out = append(out, EventSource{Slug: x.Key, Title: x.Title, Kind: "events", Table: x.Table, Sessions: !x.NoSession})
	}
	return out, nil
}

// EventQueryResult is the answer of a v2 query.
type EventQueryResult struct {
	*segments.EventResult
	Truncated bool   `json:"truncated"`
	AsOf      string `json:"as_of,omitempty"`
}

// QueryEventSegments evaluates req over the events of source key.
func (s *Service) QueryEventSegments(ctx context.Context, key string, req segments.EventRequest) (*EventQueryResult, error) {
	if err := segments.ValidateEventRequest(req); err != nil {
		return nil, &segmentRequestError{err.Error()}
	}
	list, ds, at, err := s.eventSourcesAt(ctx)
	if err != nil {
		return nil, err
	}
	d := ds[key]
	if d == nil {
		return nil, &notRegisteredError{kind: "segment source", name: key}
	}
	for _, x := range list {
		if x.Key == key && x.NoSession {
			if err := noSessionScope(req.Segments); err != nil {
				return nil, err
			}
		}
	}
	ctx, cancel := context.WithTimeout(ctx, SegmentQueryTimeout)
	defer cancel()
	r, err := d.Evaluate(ctx, req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, fmt.Errorf("the segments took longer than %s: %w", SegmentQueryTimeout, err)
		}
		return nil, &segmentRequestError{err.Error()}
	}
	out := &EventQueryResult{EventResult: r, AsOf: at.UTC().Format(time.RFC3339)}
	for _, x := range list {
		if x.Key == key {
			out.Truncated = x.Truncated
		}
	}
	return out, nil
}

// noSessionScope refuses "the same session" on a source with no session
// column: there a session is only a visitor's day.
func noSessionScope(segs []segments.EventSegment) error {
	for _, x := range segs {
		if x.Within == "session" {
			return &segmentRequestError{"this table has no session column: scope the conditions to a time window, or map the session column"}
		}
		for _, c := range x.Conditions {
			if c.Kind == "sequence" && c.Scope == "session" {
				return &segmentRequestError{"this table has no session column: give the steps a time window, or map the session column"}
			}
		}
	}
	return nil
}
