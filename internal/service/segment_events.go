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
//   - properties: every key but droppedProps, ref cut to its host, keys and
//     values cut to segments.MaxValueLen, at most maxPropKeys a row; a value
//     equal to the row's raw visitor or session id is dropped (ADR-039)
//   - browser language: the l column, else the bl property, kept only
//     when it is a language tag (browserLang, ADR-040)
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
	"sort"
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
	// Users: the app's user store (ADR-041), [keyed user id, plan] each,
	// keyed with the same key as the rows' person column.
	Users [][2]string
	// UserCols, UserFields: the user store's other columns (ADR-042), and
	// each user's values in them, in the order of Users. The member list
	// shows them.
	UserCols   []string
	UserFields [][]string
}

// packedExtract is EventExtract in JSON. Dict holds each distinct string
// once ("" first); a row is [v, s, t, e, p, h, c, dv, q], where t is the
// time in seconds as the difference from the row before (the first row:
// the time itself) and every other value is its index in Dict. The
// domain column is Domain.
//
// The browser language (l) is a visitor's, not a row's (ADR-040): Langs
// is pairs of Dict indexes, [v, l, v, l, ...], one pair per visitor with
// a language, the visitor's newest. A pair per visitor is a fraction of
// a tenth column on every row, and a reader from before ADR-040 ignores
// the field.
//
// The person (pn, ADR-041) is a tenth index on a row, only on a row that
// has one (a signed-in user's): an anonymous row stays nine long, and a
// reader from before ADR-041 drops the tenth. Users are pairs of Dict
// indexes, [user, plan, user, plan, ...]. UserCols names the member
// list's fields (ADR-042) and UserFlds holds them as Dict indexes,
// len(UserCols) per user in the order of Users; a reader from before
// ADR-042 drops both.
type packedExtract struct {
	Key       string          `json:"key"`
	Title     string          `json:"title"`
	Table     string          `json:"table"`
	Domain    string          `json:"domain"`
	Truncated bool            `json:"truncated,omitempty"`
	NoSession bool            `json:"no_session,omitempty"`
	Dict      []string        `json:"dict"`
	Rows      json.RawMessage `json:"rows"`
	Langs     []int           `json:"langs,omitempty"`
	Users     []int           `json:"users,omitempty"`
	UserCols  []string        `json:"user_cols,omitempty"`
	UserFlds  []int           `json:"user_fields,omitempty"`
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
	var langs []int
	langOf := map[int]bool{} // visitors with a language already
	for _, r := range x.Rows {
		if len(r) < segments.MinEventColumns {
			continue
		}
		t, err := strconv.ParseInt(r[3], 10, 64)
		if err != nil {
			continue
		}
		if n > 0 {
			buf.WriteByte(',')
		}
		fmt.Fprintf(&buf, "[%d,%d,%d,%d,%d,%d,%d,%d,%d", id(r[1]), id(r[2]), t-prev, id(r[4]), id(r[5]), id(r[6]), id(r[7]), id(r[8]), id(r[9]))
		if pn := colAt(r, 11); pn != "" {
			fmt.Fprintf(&buf, ",%d", id(pn))
		}
		buf.WriteByte(']')
		prev = t
		n++
		// Rows are newest first, so a visitor's first language is its newest.
		if len(r) > 10 && r[10] != "" {
			if v := id(r[1]); !langOf[v] {
				langOf[v] = true
				langs = append(langs, v, id(r[10]))
			}
		}
	}
	buf.WriteByte(']')
	var users, flds []int
	for i, u := range x.Users {
		users = append(users, id(u[0]), id(u[1]))
		for j := range x.UserCols {
			v := ""
			if i < len(x.UserFields) && j < len(x.UserFields[i]) {
				v = x.UserFields[i][j]
			}
			flds = append(flds, id(v))
		}
	}
	var cols []string
	if len(flds) > 0 {
		cols = x.UserCols
	}
	return json.Marshal(packedExtract{Key: x.Key, Title: x.Title, Table: x.Table, Domain: x.Domain, Truncated: x.Truncated, NoSession: x.NoSession, Dict: dict, Rows: buf.Bytes(), Langs: langs, Users: users, UserCols: cols, UserFlds: flds})
}

// UnmarshalJSON reads the packed rows.
func (x *EventExtract) UnmarshalJSON(b []byte) error {
	var p packedExtract
	if err := json.Unmarshal(b, &p); err != nil {
		return err
	}
	*x = EventExtract{Key: p.Key, Title: p.Title, Table: p.Table, Domain: p.Domain, Truncated: p.Truncated, NoSession: p.NoSession}
	// The fields are read only when there are exactly len(UserCols) per
	// user; anything else is dropped whole, never shifted onto another user.
	nc := len(p.UserCols)
	if nc == 0 || len(p.UserFlds) != nc*(len(p.Users)/2) {
		nc = 0
	}
	for i := 0; i+1 < len(p.Users); i += 2 {
		if p.Users[i] > 0 && p.Users[i] < len(p.Dict) && p.Users[i+1] >= 0 && p.Users[i+1] < len(p.Dict) {
			x.Users = append(x.Users, [2]string{p.Dict[p.Users[i]], p.Dict[p.Users[i+1]]})
			if nc == 0 {
				continue
			}
			f := make([]string, nc)
			for j := range f {
				if k := p.UserFlds[i/2*nc+j]; k >= 0 && k < len(p.Dict) {
					f[j] = p.Dict[k]
				}
			}
			x.UserFields = append(x.UserFields, f)
		}
	}
	if nc > 0 {
		x.UserCols = p.UserCols
	}
	if len(p.Rows) == 0 {
		return nil
	}
	var rows [][]int64
	if err := json.Unmarshal(p.Rows, &rows); err != nil {
		return fmt.Errorf("event extract %s: %w", p.Key, err)
	}
	str := func(i int64) (string, bool) {
		if i < 0 || i >= int64(len(p.Dict)) {
			return "", false
		}
		return p.Dict[i], true
	}
	lang := map[int64]string{} // visitor index -> language
	for i := 0; i+1 < len(p.Langs); i += 2 {
		if l, ok := str(int64(p.Langs[i+1])); ok {
			lang[int64(p.Langs[i])] = l
		}
	}
	x.Rows = make([][]string, 0, len(rows))
	var t int64
	for _, r := range rows {
		if len(r) < 9 {
			continue
		}
		t += r[2]
		row := []string{p.Domain, "", "", strconv.FormatInt(t, 10), "", "", "", "", "", "", lang[r[0]]}
		if len(r) > 9 {
			// A signed-in row: the person is its twelfth column.
			v, good := str(r[9])
			if !good {
				continue
			}
			row = append(row, v)
		}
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
	// People: the source knows signed-in users (a person column or a
	// user store), so it can count people (ADR-041).
	People bool `json:"people"`
	// Plans: the source has a user store with a plan column.
	Plans bool `json:"plans"`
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
// is not one. withProps: fact_events with its props column, events_typed
// with its bl column (ADR-040); the build tries without on an error, for
// a table from before the column.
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
			"  session_referrer AS h, country AS c, device_type AS dv, " + q + " AS q,\n" +
			"  CAST(NULL AS STRING) AS l\n" +
			"FROM " + fq + "\n" +
			"WHERE edge_time >= " + since + " AND event_type NOT IN (" + noiseList() + ")\n" +
			"ORDER BY t DESC\n" + limit
	case "events_typed":
		l := "CAST(NULL AS STRING)"
		if withProps {
			l = "bl"
		}
		return "SELECT site AS d, coalesce(nullif(uid, ''), sid) AS v, sid AS s,\n" +
			"  CAST(unix_timestamp(event_ts_utc) AS BIGINT) AS t,\n" +
			"  CASE WHEN e = 'click' AND sel RLIKE '^[A-Za-z0-9_.-]+$' THEN sel ELSE e END AS e,\n" +
			"  path AS p, ref_host AS h, country AS c, device AS dv, CAST(NULL AS STRING) AS q,\n" +
			"  " + l + " AS l\n" +
			"FROM " + fq + "\n" +
			"WHERE NOT is_bot AND sid IS NOT NULL AND sid <> '' AND event_ts_utc >= " + since + "\n" +
			"  AND e NOT IN (" + noiseList() + ")\n" +
			"ORDER BY t DESC\n" + limit
	}
	return ""
}

// readyOptionalColumn is the column a Ready table may lack (the one
// readyExtractSQL reads only with withProps).
func readyOptionalColumn(table string) string {
	switch table {
	case "fact_events":
		return "props"
	case "events_typed":
		return "bl"
	}
	return ""
}

// isMissingColumn reports whether err is Spark's error for an unknown
// column col: UNRESOLVED_COLUMN (Spark 3.4 and later) or "cannot resolve"
// (earlier), naming that column.
func isMissingColumn(err error, col string) bool {
	if err == nil || col == "" {
		return false
	}
	msg := err.Error()
	if !strings.Contains(msg, "UNRESOLVED_COLUMN") && !strings.Contains(strings.ToLower(msg), "cannot resolve") {
		return false
	}
	return strings.Contains(msg, "`"+col+"`") || strings.Contains(msg, "'"+col+"'")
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

// isRawID reports whether s is one of the non-empty ids.
func isRawID(s string, ids []string) bool {
	for _, id := range ids {
		if id != "" && s == id {
			return true
		}
	}
	return false
}

// maxPropKeys caps the properties of one row: the beacon endpoint is
// public, so a sender chooses how many keys a row has.
const maxPropKeys = 30

// droppedProps are the keys an extract never carries (ADR-039): uid, sid
// and aid are raw ids that would sit beside the keyed ones (aid is the
// signed-in user's id); t is the event's own time, and e and p copy the
// event and page columns. bl is the browser language, which has its own
// column (ADR-040).
var droppedProps = map[string]bool{"uid": true, "sid": true, "aid": true, "t": true, "e": true, "p": true, "bl": true}

// langTag is a BCP 47 language tag as browsers send it: a language of 2
// or 3 letters, then up to three subtags (script, region, variant).
var langTag = regexp.MustCompile(`^[A-Za-z]{2,3}(-[A-Za-z0-9]{1,8}){0,3}$`)

// browserLang is the browser language of a row (ADR-040): col, the
// table's own language column, else the bl key of the properties raw (a
// JSON object). The beacon endpoint is public, so only a language tag is
// kept, in its usual case: "fi-FI", "zh-Hant-TW", "en".
func browserLang(col, raw string) string {
	v := strings.TrimSpace(col)
	if v == "" && raw != "" {
		var m map[string]any
		if json.Unmarshal([]byte(raw), &m) == nil {
			v, _ = m["bl"].(string)
			v = strings.TrimSpace(v)
		}
	}
	if !langTag.MatchString(v) {
		return ""
	}
	parts := strings.Split(v, "-")
	parts[0] = strings.ToLower(parts[0])
	for i := 1; i < len(parts); i++ {
		switch len(parts[i]) {
		case 2:
			parts[i] = strings.ToUpper(parts[i])
		case 4:
			parts[i] = strings.ToUpper(parts[i][:1]) + strings.ToLower(parts[i][1:])
		default:
			parts[i] = strings.ToLower(parts[i])
		}
	}
	return strings.Join(parts, "-")
}

// colAt is r[i], or "" for a row too short to have it.
func colAt(r []string, i int) string {
	if i < len(r) {
		return r[i]
	}
	return ""
}

// eventProps is a JSON object of properties, each value a string cut to
// segments.MaxValueLen (ADR-039). droppedProps are left out, ref is cut
// to its host, and a value equal to one of ids (the row's raw visitor
// and session ids) is dropped. A key is cut to the same length, and a
// row keeps its first maxPropKeys keys in name order.
func eventProps(raw string, ids ...string) string {
	if raw == "" {
		return ""
	}
	var m map[string]any
	if json.Unmarshal([]byte(raw), &m) != nil {
		return ""
	}
	names := make([]string, 0, len(m))
	for k := range m {
		if !droppedProps[k] {
			names = append(names, k)
		}
	}
	sort.Strings(names)
	out := map[string]string{}
	for _, k := range names {
		if len(out) == maxPropKeys {
			break
		}
		v := m[k]
		s, ok := v.(string)
		if !ok {
			s = fmt.Sprint(v)
		}
		if isRawID(s, ids) {
			continue
		}
		if k == "ref" {
			if s = refHost(s); s == "" {
				continue
			}
		}
		out[cutProp(k)] = cutProp(s)
	}
	if len(out) == 0 {
		return ""
	}
	b, _ := json.Marshal(out)
	return string(b)
}

// cutProp cuts a property key or value to segments.MaxValueLen.
func cutProp(s string) string {
	if len(s) > segments.MaxValueLen {
		return s[:segments.MaxValueLen]
	}
	return s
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
	out, notes, failed, err := s.buildEventExtracts(ctx)
	return out, append(notes, failed...), err
}

// buildEventExtracts is BuildEventExtracts with the sources that failed or
// ran out of time apart from the other notes.
func (s *Service) buildEventExtracts(ctx context.Context) (out []EventExtract, notes, failed []string, err error) {
	// The extract SQL and the segment key belong to the Mac (ADR-038
	// slice 1); a Lambda never builds an extract, whatever its wiring.
	if s.catalogSnapshotFn == nil || os.Getenv("AWS_LAMBDA_FUNCTION_NAME") != "" {
		return nil, nil, nil, nil
	}
	m, err := workspace.Load(s.workspace)
	if err != nil || m == nil {
		return nil, nil, nil, err
	}
	// Opt-in, like the snapshot itself (ADR-036): only a workspace with a
	// "segments" key in clavesa.json has event sources. A hosted UI from
	// before ADR-038 serves the snapshot's events to its viewers.
	if m.Segments == nil {
		// An admin may have chosen columns on the hosted UI, which said
		// "the Mac builds this data on its next run": say why it did not
		// (omatienoo-traffic, 2026-12-08).
		if maps, _ := s.buildMappings(ctx); len(maps) > 0 {
			return nil, []string{fmt.Sprintf(`segments: %d mapped table(s) not built: clavesa.json has no "segments" block (add "segments": {} to turn segments on)`, len(maps))}, nil, nil
		}
		return nil, nil, nil, nil
	}
	_, refs, err := s.catalogSnapshotFn(ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	var key []byte
	for _, t := range refs {
		if readyExtractSQL(t.Database, t.Table, false) == "" {
			continue
		}
		if key == nil {
			if key, err = segmentKey(m.Name); err != nil {
				return nil, nil, nil, fmt.Errorf("the segment key: %w", err)
			}
		}
		sql := readyExtractSQL(t.Database, t.Table, true)
		res, err := s.Query(ctx, sql, QueryOptions{Dir: t.Dir, MaxRows: EventExtractRows})
		if col := readyOptionalColumn(t.Table); err != nil && isMissingColumn(err, col) {
			// fact_events without a props column, events_typed without bl:
			// a table from before the column. Only that error retries; a
			// timeout or a permission error is reported as it is.
			notes = append(notes, fmt.Sprintf("segments: %s.%s has no %s column; built without it", t.Database, t.Table, col))
			res, err = s.Query(ctx, readyExtractSQL(t.Database, t.Table, false), QueryOptions{Dir: t.Dir, MaxRows: EventExtractRows})
		}
		if err != nil {
			failed = append(failed, fmt.Sprintf("segments: %s.%s: %v", t.Database, t.Table, err))
			continue
		}
		out = append(out, splitBySite(key, t.Database+"."+t.Table, t.Table, res.Rows, res.Truncated)...)
	}
	// Mapped tables (ADR-038 point 1): the columns an admin chose, with
	// the same extract rules. The mapping is checked against the table's
	// current columns at every build.
	maps, mnotes := s.buildMappings(ctx)
	notes = append(notes, mnotes...)
	if len(maps) > 0 {
		cat, err := s.segmentCatalog(ctx)
		if err != nil {
			failed = append(failed, "segments: the mapped tables: "+err.Error())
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
				failed = append(failed, "segments: mapped tables left out, out of time: "+strings.Join(left, ", "))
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
					return nil, nil, nil, fmt.Errorf("the segment key: %w", err)
				}
			}
			res, err := s.Query(ctx, sql, QueryOptions{Dir: dirOf[mp.Table], MaxRows: EventExtractRows})
			if err != nil {
				failed = append(failed, fmt.Sprintf("segments: %s: %v", mp.Table, err))
				continue
			}
			x := EventExtract{Key: mappedSourceKey(t.Name), Title: t.Name, Table: mp.Table, Truncated: res.Truncated, NoSession: mp.Roles.Session == ""}
			for _, r := range res.Rows {
				if row := mappedRow(key, r); row != nil {
					x.Rows = append(x.Rows, row)
				}
			}
			if mp.Users != nil {
				users, cols, fields, note, err := s.buildUsers(ctx, key, *mp.Users, cat, dirOf[mp.Users.Table])
				if err != nil {
					failed = append(failed, err.Error())
				}
				if note != "" {
					notes = append(notes, note)
				}
				x.Users, x.UserCols, x.UserFields = users, cols, fields
			}
			out = append(out, x)
		}
	}
	return out, notes, failed, nil
}

// buildUsers reads a mapping's user store (ADR-041): every user id keyed
// with the extract's key, beside its plan, and the store's other columns
// for the member list (ADR-042). A store that cannot be read leaves the
// source without users and says why; the error is a read that failed.
func (s *Service) buildUsers(ctx context.Context, key []byte, u SegmentUsers, cat []catalogEntry, dir string) ([][2]string, []string, [][]string, string, error) {
	if err := s.validateUsers(&u, cat); err != nil {
		return nil, nil, nil, "segments: " + err.Error(), nil
	}
	cols := userFieldColumns(u, cat)
	sql := usersExtractSQL(u, cols...)
	if sql == "" {
		return nil, nil, nil, "segments: users: " + u.Table + " cannot be read", nil
	}
	res, err := s.Query(ctx, sql, QueryOptions{Dir: dir, MaxRows: EventExtractRows})
	if err != nil {
		return nil, nil, nil, "", fmt.Errorf("segments: users %s: %w", u.Table, err)
	}
	users, fields := usersFromRows(key, res.Rows, len(cols))
	if len(cols) == 0 {
		fields = nil
	}
	note := ""
	if res.Truncated {
		note = fmt.Sprintf("segments: users %s: more than %d users, the rest left out", u.Table, EventExtractRows)
	}
	return users, cols, fields, note, nil
}

// usersFromRows keys the user store's rows ([user id, plan, fields...]):
// one entry per user id, the first row of each, every value trimmed and
// cut to segments.MaxValueLen.
func usersFromRows(key []byte, rows [][]string, nf int) ([][2]string, [][]string) {
	seen := map[string]bool{}
	users := make([][2]string, 0, len(rows))
	fields := make([][]string, 0, len(rows))
	for _, r := range rows {
		if len(r) < 2 || strings.TrimSpace(r[0]) == "" || seen[r[0]] {
			continue
		}
		seen[r[0]] = true
		users = append(users, [2]string{keyed(key, r[0]), cutProp(strings.TrimSpace(r[1]))})
		f := make([]string, nf)
		for j := range f {
			f[j] = cutProp(strings.TrimSpace(colAt(r, 2+j)))
		}
		fields = append(fields, f)
	}
	return users, fields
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
		d := segments.NewEventDataset(evs, x.Domain, loc)
		if len(x.Users) > 0 {
			users := make(map[string]string, len(x.Users))
			for _, u := range x.Users {
				users[u[0]] = u[1]
			}
			d.SetUsers(users)
			if len(x.UserCols) > 0 && len(x.UserFields) == len(x.Users) {
				f := make(map[string][]string, len(x.Users))
				for i, u := range x.Users {
					f[u[0]] = x.UserFields[i]
				}
				d.SetUserFields(x.UserCols, f)
			}
		}
		ds[x.Key] = d
	}
	// Only the extracts' names and flags are used after the parse: the
	// rows are dropped, so a Lambda keeps one copy of the events. A new
	// slice, since list may be the published snapshot's own.
	meta := make([]EventExtract, len(list))
	for i, x := range list {
		x.Rows, x.Users, x.UserFields = nil, nil, nil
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
	list, ds, err := s.eventSources(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]EventSource, 0, len(list))
	for _, x := range list {
		src := EventSource{Slug: x.Key, Title: x.Title, Kind: "events", Table: x.Table, Sessions: !x.NoSession}
		if d := ds[x.Key]; d != nil {
			src.People = d.HasPeople()
			src.Plans = d.HasPlans()
		}
		out = append(out, src)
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
