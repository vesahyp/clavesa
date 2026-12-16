package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/vesahyp/clavesa/internal/segments"
	"github.com/vesahyp/clavesa/internal/workspace"
)

// The data choice of the segment builder (ADR-038 point 1): the tables of
// the workspace that qualify, and a column mapping for a table that is
// not Ready. A mapping names which column is the visitor, the session,
// the time, the page, the referrer and the event name. The Mac builds the
// mapped table's extract with the same rules as a Ready table's (keyed
// ids, referrer host only, page path only); the hosted side never reads
// the table.

// SegmentRoles are the mapped columns. Visitor or Session, and Time, are
// required; the others are optional.
type SegmentRoles struct {
	Visitor  string `json:"visitor,omitempty"`
	Session  string `json:"session,omitempty"`
	Time     string `json:"time,omitempty"`
	Page     string `json:"page,omitempty"`
	Referrer string `json:"referrer,omitempty"`
	Event    string `json:"event,omitempty"`
	// Properties: the event's properties, a map<string,string>, a JSON
	// string or a URL query string. Every key reaches the extract
	// (ADR-039).
	Properties string `json:"properties,omitempty"`
	// Person: the person the event belongs to (ADR-041), the pipeline's
	// person_id: the signed-in user where known, else the browser id.
	// Keyed like the visitor. Turns on the people scope.
	Person string `json:"person,omitempty"`
}

// SegmentUsers names the app's own user store (ADR-041): a table with
// one row per user, its user id (the same id the site passes to
// setAuthId) and its plan. In the people scope every user of it is a
// person, also one with no events in the range.
type SegmentUsers struct {
	// Table is "<database>.<table>".
	Table string `json:"table"`
	User  string `json:"user"`
	Plan  string `json:"plan,omitempty"`
}

func (r SegmentRoles) list() []struct{ role, col string } {
	return []struct{ role, col string }{
		{"visitor", r.Visitor}, {"session", r.Session}, {"time", r.Time},
		{"page", r.Page}, {"referrer", r.Referrer}, {"event", r.Event},
		{"properties", r.Properties}, {"person", r.Person},
	}
}

// SegmentMapping is the mapping of one table.
type SegmentMapping struct {
	// Table is "<database>.<table>".
	Table string       `json:"table"`
	Roles SegmentRoles `json:"roles"`
	// Users: the app's user store for the people scope (ADR-041), or nil.
	Users   *SegmentUsers `json:"users,omitempty"`
	SavedAt string        `json:"saved_at,omitempty"`
}

// SegmentMappings is the stored document: every mapping of the workspace.
type SegmentMappings struct {
	Mappings []SegmentMapping `json:"mappings"`
}

// MappingsKey is the store key of the mappings: one document, so a save
// and a delete are both a conditional rewrite, as for saved segments
// (the hosted Lambda may Get and Put the segments/ prefix, nothing else).
// segments/<workspace>/sources/mappings.json on the hosted UI,
// .clavesa/segments/sources/mappings.json on the Mac. A dashboard slug has
// no "/", so no saved-segment route reaches it.
const MappingsKey = "sources/mappings"

// HostedSegmentObject is the data-bucket key of a segment store key of a
// workspace: segments/<workspace>/<key>.json (ADR-037 point 5).
func HostedSegmentObject(ws, key string) string { return "segments/" + ws + "/" + key + ".json" }

// SegmentColumn is a column of a table, as the catalog lists it.
type SegmentColumn struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// Table status values.
const (
	TableReady  = "ready"  // the tracker pipeline's table: nothing to set up
	TableMapped = "mapped" // has a mapping
	TableMap    = "map"    // can be mapped; Note says what the guess did not find
	TableCannot = "cannot" // cannot make segments (unsafe names); Reason says why
)

// SegmentTable is one table of the data choice.
type SegmentTable struct {
	Database string `json:"database"`
	Table    string `json:"table"`
	Status   string `json:"status"`
	Reason   string `json:"reason,omitempty"`
	// Note: for a table to map, which role the column-name guess found no
	// column for ("no visitor column found, choose one"). It never blocks:
	// the admin picks any column for each role (Vesa, 2026-12-08).
	Note    string          `json:"note,omitempty"`
	Columns []SegmentColumn `json:"columns"`
	// Suggest: the roles clavesa guesses from the column names and types.
	Suggest SegmentRoles `json:"suggest"`
	// SuggestUsers: a user store of the same database that the guess
	// found (a dim_user table with a user id column), or nil (ADR-041).
	SuggestUsers *SegmentUsers   `json:"suggest_users,omitempty"`
	Mapping      *SegmentMapping `json:"mapping,omitempty"`
	// Sources are the event sources this table gives now (slugs of GET
	// /segments/sources). A mapped table has none until the Mac has
	// built its extract.
	Sources []string `json:"sources"`
}

// SegmentTablesResult is the answer of GET /segments/tables.
type SegmentTablesResult struct {
	Tables []SegmentTable `json:"tables"`
	// CanMap: this person may save a mapping (an admin, or the Mac).
	CanMap bool     `json:"can_map"`
	Notes  []string `json:"notes,omitempty"`
}

type canMapKey struct{}

// WithCanMap marks whether the request's person may save a mapping. The
// hosted server sets it (admins only, ADR-038 point 1); with no mark the
// Mac's own UI may.
func WithCanMap(ctx context.Context, ok bool) context.Context {
	return context.WithValue(ctx, canMapKey{}, ok)
}

// CanMapSegments reports whether the request's person may save a mapping.
func CanMapSegments(ctx context.Context) bool { return canMap(ctx) }

func canMap(ctx context.Context) bool {
	v, set := ctx.Value(canMapKey{}).(bool)
	return !set || v
}

// mappingForbiddenError: a viewer tried an admin's change (a mapping,
// a chart note).
type mappingForbiddenError struct{ what string }

func (e mappingForbiddenError) Error() string {
	what := e.what
	if what == "" {
		what = "choose the columns"
	}
	return "only an admin of the workspace can " + what
}

// IsMappingForbidden reports whether err is a viewer's refused mapping.
func IsMappingForbidden(err error) bool {
	var e mappingForbiddenError
	return errors.As(err, &e)
}

// SegmentCatalogFunc returns the catalog listing (the GET
// /workspace/tables body) the data choice reads its tables from.
type SegmentCatalogFunc func(ctx context.Context) (json.RawMessage, error)

// WithSegmentCatalog sets where the data choice reads the catalog (the
// hosted Lambda: the published snapshot's catalog). Default: the Mac's
// catalog listing.
func (s *Service) WithSegmentCatalog(fn SegmentCatalogFunc) *Service {
	s.segCatalogFn = fn
	return s
}

// HostedMappingsFunc reads the mappings an admin saved on the hosted UI
// (nil, nil when there are none). The Mac reads them with its own AWS
// identity when it builds the extracts.
type HostedMappingsFunc func(ctx context.Context) ([]byte, error)

// WithHostedMappings sets how the Mac reads the hosted UI's mappings.
func (s *Service) WithHostedMappings(fn HostedMappingsFunc) *Service {
	s.hostedMappingsFn = fn
	return s
}

func (s *Service) segmentCatalog(ctx context.Context) ([]catalogEntry, error) {
	var body json.RawMessage
	var err error
	switch {
	case s.segCatalogFn != nil:
		body, err = s.segCatalogFn(ctx)
	case s.catalogSnapshotFn != nil:
		body, _, err = s.catalogSnapshotFn(ctx)
	default:
		return nil, nil
	}
	if err != nil || len(body) == 0 {
		return nil, err
	}
	return parseCatalog(body)
}

// parseCatalog reads the tables of a catalog listing (GET
// /workspace/tables).
func parseCatalog(body json.RawMessage) ([]catalogEntry, error) {
	if len(body) == 0 {
		return nil, nil
	}
	var cat struct {
		Tables []catalogEntry `json:"tables"`
	}
	if err := json.Unmarshal(body, &cat); err != nil {
		return nil, fmt.Errorf("the catalog listing: %w", err)
	}
	return cat.Tables, nil
}

type catalogEntry struct {
	Database string          `json:"database"`
	Name     string          `json:"name"`
	Columns  []SegmentColumn `json:"columns"`
}

// systemDatabase: the workspace's own system tables (runs, node_runs)
// are never a segment source.
func (s *Service) systemDatabase(db string) bool {
	if m, _ := workspace.Load(s.workspace); m != nil && m.SystemCatalog != "" {
		if db == m.SystemCatalog || strings.HasPrefix(db, m.SystemCatalog+"__") {
			return true
		}
	}
	return strings.Contains(db, "_system__") || strings.HasSuffix(db, "_system")
}

func baseType(t string) string {
	t = strings.ToLower(strings.TrimSpace(t))
	if i := strings.IndexAny(t, "<("); i >= 0 {
		t = t[:i]
	}
	return t
}

func isTextType(t string) bool {
	switch baseType(t) {
	case "string", "varchar", "char":
		return true
	}
	return false
}

// isPropsType: a column that can hold event properties.
func isPropsType(t string) bool {
	switch baseType(t) {
	case "map", "struct", "string", "varchar":
		return true
	}
	return false
}

func isIDType(t string) bool {
	switch baseType(t) {
	case "string", "varchar", "char", "int", "integer", "bigint", "long":
		return true
	}
	return false
}

// idName: a column name that can hold a visitor or session id.
func idName(n string) bool {
	n = strings.ToLower(n)
	for _, w := range []string{"id", "user", "visitor", "session"} {
		if strings.Contains(n, w) {
			return true
		}
	}
	return false
}

func isTimeType(t string) bool {
	switch baseType(t) {
	case "timestamp", "timestamp_ntz", "date":
		return true
	}
	return false
}

// roleFits reports whether a column of type t can take role.
func roleFits(role, t string) bool {
	switch role {
	case "visitor", "session", "person":
		return isIDType(t)
	case "time":
		return isTimeType(t)
	case "properties":
		return isPropsType(t)
	default:
		return isTextType(t)
	}
}

// suggestRoles guesses the roles from the column names and types.
func suggestRoles(cols []SegmentColumn) SegmentRoles {
	pickIf := func(fits func(string) bool, names ...string) string {
		for _, n := range names {
			for _, c := range cols {
				if strings.EqualFold(c.Name, n) && fits(c.Type) {
					return c.Name
				}
			}
		}
		for _, n := range names {
			for _, c := range cols {
				if strings.Contains(strings.ToLower(c.Name), n) && fits(c.Type) {
					return c.Name
				}
			}
		}
		return ""
	}
	pick := func(role string, names ...string) string {
		return pickIf(func(t string) bool { return roleFits(role, t) }, names...)
	}
	// The time: a timestamp before a date, so that the events of a day
	// keep their order (a table with both a day and an event_ts column).
	timeNames := []string{"edge_time", "event_ts_utc", "event_ts", "timestamp", "event_time", "ts", "time", "event_date", "date", "day"}
	tm := pickIf(func(t string) bool { return baseType(t) != "date" && isTimeType(t) }, timeNames...)
	if tm == "" {
		tm = pick("time", timeNames...)
	}
	return SegmentRoles{
		Visitor:  pick("visitor", "visitor_id", "canonical_user_id", "user_id", "uid", "visitor", "user"),
		Session:  pick("session", "session_id", "sid", "session"),
		Time:     tm,
		Page:     pick("page", "page_path", "path", "page", "url"),
		Referrer: pick("referrer", "referrer_host", "session_referrer", "referer_domain", "referrer", "referer", "ref_host"),
		Event:    pick("event", "event_type", "event_name", "event", "e"),
		Properties: pickIf(func(t string) bool { b := baseType(t); return b == "map" || b == "struct" },
			"props", "properties", "event_properties", "params", "q"),
		Person: pickIf(func(t string) bool { return roleFits("person", t) }, "person_id", "person"),
	}
}

// userTableNames are the names a user store is guessed by (ADR-041).
var userTableNames = []string{"dim_user", "dim_users", "users"}

// suggestUsers finds a user store in database db: a table named like
// one, with a user id column, and a plan column when it has one.
func suggestUsers(cat []catalogEntry, db string) *SegmentUsers {
	for _, n := range userTableNames {
		for _, t := range cat {
			if t.Database != db || !strings.EqualFold(t.Name, n) {
				continue
			}
			u := &SegmentUsers{Table: t.Database + "." + t.Name}
			for _, c := range t.Columns {
				switch strings.ToLower(c.Name) {
				case "user_id":
					u.User = c.Name
				case "plan":
					u.Plan = c.Name
				}
			}
			if u.User != "" {
				return u
			}
		}
	}
	return nil
}

// SegmentTables lists the workspace's tables for the data choice.
func (s *Service) SegmentTables(ctx context.Context) (*SegmentTablesResult, error) {
	out := &SegmentTablesResult{Tables: []SegmentTable{}, CanMap: canMap(ctx) && !(s.segStore == nil && s.segReadOnly)}
	cat, err := s.segmentCatalog(ctx)
	if err != nil {
		out.Notes = append(out.Notes, "the tables could not be read: "+err.Error())
	}
	maps, _, err := s.readMappings(ctx)
	if err != nil {
		return nil, err
	}
	byTable := map[string]*SegmentMapping{}
	for i := range maps {
		byTable[maps[i].Table] = &maps[i]
	}
	srcByTable := map[string][]string{}
	if list, _, err := s.eventSources(ctx); err == nil {
		for _, x := range list {
			srcByTable[x.Table] = append(srcByTable[x.Table], x.Key)
		}
	}
	for _, t := range cat {
		if s.systemDatabase(t.Database) {
			continue
		}
		fq := t.Database + "." + t.Name
		st := SegmentTable{Database: t.Database, Table: t.Name, Columns: t.Columns, Suggest: suggestRoles(t.Columns), Mapping: byTable[fq], Sources: srcByTable[fq]}
		if st.Columns == nil {
			st.Columns = []SegmentColumn{}
		}
		if st.Sources == nil {
			st.Sources = []string{}
		}
		st.Status, st.Reason = tableStatus(t)
		if st.Status == TableMap {
			st.Note = guessNote(st.Suggest)
			st.SuggestUsers = suggestUsers(cat, t.Database)
		}
		if st.Status == TableMap && st.Mapping != nil {
			st.Status = TableMapped
		}
		out.Tables = append(out.Tables, st)
	}
	rank := map[string]int{TableReady: 0, TableMapped: 1, TableMap: 2, TableCannot: 3}
	sort.SliceStable(out.Tables, func(i, j int) bool {
		a, b := out.Tables[i], out.Tables[j]
		if rank[a.Status] != rank[b.Status] {
			return rank[a.Status] < rank[b.Status]
		}
		// The tables the guess found the columns of come first.
		if (a.Note == "") != (b.Note == "") {
			return a.Note == ""
		}
		return a.Database+"."+a.Table < b.Database+"."+b.Table
	})
	return out, nil
}

// tableStatus says whether a table can be mapped. Every table of the
// workspace can, whatever its columns (Vesa, 2026-12-08: the guess only
// pre-fills); the exceptions are names that cannot go into the fixed
// extract SQL, and a table with no such column at all.
func tableStatus(t catalogEntry) (string, string) {
	if !safeName.MatchString(t.Database) || !safeName.MatchString(t.Name) {
		return TableCannot, "its name has characters other than letters, digits and _"
	}
	if readyExtractSQL(t.Database, t.Name, false) != "" {
		return TableReady, ""
	}
	for _, c := range t.Columns {
		if safeName.MatchString(c.Name) {
			return TableMap, ""
		}
	}
	return TableCannot, "no column has a name of only letters, digits and _"
}

// guessNote says which required role the guess found no column for.
func guessNote(g SegmentRoles) string {
	id := g.Visitor != "" || g.Session != ""
	switch {
	case !id && g.Time == "":
		return "no visitor or time column found, choose them"
	case !id:
		return "no visitor column found, choose one"
	case g.Time == "":
		return "no time column found, choose one"
	}
	return ""
}

// validateMapping checks a mapping against the table's current columns:
// each named column exists and has a safe name. Any column can take any
// role; the extract casts each one (mappedExtractSQL).
func validateMapping(m SegmentMapping, t catalogEntry) error {
	if m.Roles.Visitor == "" && m.Roles.Session == "" {
		return errors.New("choose the visitor column (or the session column)")
	}
	if m.Roles.Time == "" {
		return errors.New("choose the time column")
	}
	types := map[string]string{}
	for _, c := range t.Columns {
		types[c.Name] = c.Type
	}
	for _, r := range m.Roles.list() {
		if r.col == "" {
			continue
		}
		if !safeName.MatchString(r.col) {
			return fmt.Errorf("%s: column %q cannot be used (only letters, digits and _)", r.role, r.col)
		}
		if _, ok := types[r.col]; !ok {
			return fmt.Errorf("%s: %s has no column %q", r.role, m.Table, r.col)
		}
		if r.role == "properties" && !isPropsType(types[r.col]) {
			return fmt.Errorf("properties: column %q is a %s; it must be a map, a struct or a string", r.col, types[r.col])
		}
	}
	return nil
}

// validateUsers checks a user store against the catalog: a table of the
// workspace (no system table), its columns present and safely named.
func (s *Service) validateUsers(u *SegmentUsers, cat []catalogEntry) error {
	if u == nil {
		return nil
	}
	var t *catalogEntry
	for i := range cat {
		if cat[i].Database+"."+cat[i].Name == u.Table && !s.systemDatabase(cat[i].Database) {
			t = &cat[i]
		}
	}
	if t == nil {
		return fmt.Errorf("users: %s is not a table of the workspace", u.Table)
	}
	if !safeName.MatchString(t.Database) || !safeName.MatchString(t.Name) {
		return fmt.Errorf("users: %s has characters other than letters, digits and _", u.Table)
	}
	if u.User == "" {
		return errors.New("users: choose the user id column")
	}
	cols := map[string]bool{}
	for _, c := range t.Columns {
		cols[c.Name] = true
	}
	for role, col := range map[string]string{"user": u.User, "plan": u.Plan} {
		if col == "" {
			continue
		}
		if !safeName.MatchString(col) {
			return fmt.Errorf("users: %s column %q cannot be used (only letters, digits and _)", role, col)
		}
		if !cols[col] {
			return fmt.Errorf("users: %s has no column %q", u.Table, col)
		}
	}
	return nil
}

// userFieldColumns are the user store's columns a member list shows
// (ADR-042): every column but the user id, in the table's order, at
// most segments.MaxMemberFields; a column with an unsafe name is left
// out. The raw user id stays on the Mac: a member is known by its keyed
// id.
func userFieldColumns(u SegmentUsers, cat []catalogEntry) []string {
	var out []string
	for _, t := range cat {
		if t.Database+"."+t.Name != u.Table {
			continue
		}
		for _, c := range t.Columns {
			if c.Name == u.User || !safeName.MatchString(c.Name) {
				continue
			}
			if len(out) == segments.MaxMemberFields {
				break
			}
			out = append(out, c.Name)
		}
	}
	return out
}

// usersExtractSQL is the fixed SQL of a user store: its user id and plan,
// then the fields of the member list, every identifier a checked name.
// "" when a name is not safe.
func usersExtractSQL(u SegmentUsers, fields ...string) string {
	db, table, ok := strings.Cut(u.Table, ".")
	if !ok || !safeName.MatchString(db) || !safeName.MatchString(table) || !safeName.MatchString(u.User) {
		return ""
	}
	plan := "CAST(NULL AS STRING)"
	if u.Plan != "" {
		if !safeName.MatchString(u.Plan) {
			return ""
		}
		plan = "CAST(" + u.Plan + " AS STRING)"
	}
	cols := ""
	for i, f := range fields {
		if !safeName.MatchString(f) {
			return ""
		}
		cols += fmt.Sprintf(", CAST(%s AS STRING) AS f%d", f, i)
	}
	return "SELECT CAST(" + u.User + " AS STRING) AS u, " + plan + " AS plan" + cols + "\n" +
		"FROM " + db + "." + table + "\n" +
		"WHERE " + u.User + " IS NOT NULL\n" +
		fmt.Sprintf("LIMIT %d", EventExtractRows+1)
}

func (s *Service) readMappings(ctx context.Context) ([]SegmentMapping, string, error) {
	data, version, err := s.segmentStore().Get(ctx, MappingsKey)
	if errors.Is(err, os.ErrNotExist) {
		return []SegmentMapping{}, "", nil
	}
	if err != nil {
		return nil, "", err
	}
	var doc SegmentMappings
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, "", fmt.Errorf("the column mappings: %w", err)
	}
	if doc.Mappings == nil {
		doc.Mappings = []SegmentMapping{}
	}
	return doc.Mappings, version, nil
}

// MaxSegmentMappings caps the mappings of a workspace.
const MaxSegmentMappings = 20

// SaveSegmentMapping saves (or replaces) the mapping of a table, or
// removes it when del is set. Admins only on the hosted UI.
func (s *Service) SaveSegmentMapping(ctx context.Context, m SegmentMapping, del bool) (*SegmentTablesResult, error) {
	if !canMap(ctx) {
		return nil, mappingForbiddenError{}
	}
	if s.segStore == nil && s.segReadOnly {
		return nil, segmentsReadOnlyError{}
	}
	m.Table = strings.TrimSpace(m.Table)
	if !del {
		cat, err := s.segmentCatalog(ctx)
		if err != nil {
			return nil, err
		}
		var found *catalogEntry
		for i := range cat {
			if cat[i].Database+"."+cat[i].Name == m.Table && !s.systemDatabase(cat[i].Database) {
				found = &cat[i]
			}
		}
		if found == nil {
			return nil, &notRegisteredError{kind: "table", name: m.Table}
		}
		switch st, reason := tableStatus(*found); st {
		case TableReady:
			return nil, &segmentRequestError{m.Table + " is ready as it is; it needs no mapping"}
		case TableCannot:
			return nil, &segmentRequestError{m.Table + " cannot make segments: " + reason}
		}
		if err := validateMapping(m, *found); err != nil {
			return nil, &segmentRequestError{err.Error()}
		}
		if err := s.validateUsers(m.Users, cat); err != nil {
			return nil, &segmentRequestError{err.Error()}
		}
		m.SavedAt = time.Now().UTC().Format(time.RFC3339)
	}
	s.segMu.Lock()
	err := func() error {
		defer s.segMu.Unlock()
		for attempt := 0; ; attempt++ {
			list, version, err := s.readMappings(ctx)
			if err != nil {
				return err
			}
			out := []SegmentMapping{}
			for _, x := range list {
				if x.Table != m.Table {
					out = append(out, x)
				}
			}
			if del && len(out) == len(list) {
				return &notRegisteredError{kind: "mapping", name: m.Table}
			}
			if !del {
				if len(out) >= MaxSegmentMappings {
					return &segmentRequestError{fmt.Sprintf("at most %d mapped tables; remove one first", MaxSegmentMappings)}
				}
				out = append(out, m)
			}
			data, err := json.MarshalIndent(SegmentMappings{Mappings: out}, "", "  ")
			if err != nil {
				return err
			}
			err = s.segmentStore().Put(ctx, MappingsKey, data, version)
			if errors.Is(err, ErrSegmentConflict) && attempt == 0 {
				continue
			}
			return err
		}
	}()
	if err != nil {
		return nil, err
	}
	return s.SegmentTables(ctx)
}

// buildMappings are the mappings the Mac builds extracts from: its own
// and the hosted UI's, the newer of the two per table.
func (s *Service) buildMappings(ctx context.Context) ([]SegmentMapping, []string) {
	var notes []string
	own, _, err := s.readMappings(ctx)
	if err != nil {
		notes = append(notes, "segments: the column mappings: "+err.Error())
	}
	byTable := map[string]SegmentMapping{}
	for _, m := range own {
		byTable[m.Table] = m
	}
	if s.hostedMappingsFn != nil {
		data, err := s.hostedMappingsFn(ctx)
		var doc SegmentMappings
		switch {
		case err != nil:
			notes = append(notes, "segments: the hosted UI's column mappings: "+err.Error())
		case len(data) > 0:
			if err := json.Unmarshal(data, &doc); err != nil {
				notes = append(notes, "segments: the hosted UI's column mappings: "+err.Error())
			}
		}
		for _, m := range doc.Mappings {
			if cur, ok := byTable[m.Table]; !ok || m.SavedAt > cur.SavedAt {
				byTable[m.Table] = m
			}
		}
	}
	out := make([]SegmentMapping, 0, len(byTable))
	for _, m := range byTable {
		out = append(out, m)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Table < out[j].Table })
	return out, notes
}

// mappedSourceKey is a mapped table's source key; "map-" keeps it apart
// from a Ready table's keys.
func mappedSourceKey(table string) string {
	return "map-" + strings.ReplaceAll(strings.ToLower(table), "_", "-")
}

// mappedExtractSQL is the fixed SQL of a mapped table: every identifier
// is a checked column of the table, nothing else comes from the mapping.
// The columns come out as segments.EventColumns.
// propsType is the type of the Properties column: a map or a struct is
// written as JSON, anything else as its string.
func mappedExtractSQL(database, table string, r SegmentRoles, propsType string) string {
	if !safeName.MatchString(database) || !safeName.MatchString(table) {
		return ""
	}
	for _, x := range r.list() {
		if x.col != "" && !safeName.MatchString(x.col) {
			return ""
		}
	}
	str := func(col string) string {
		if col == "" {
			return "CAST(NULL AS STRING)"
		}
		return "CAST(" + col + " AS STRING)"
	}
	ts := "CAST(" + r.Time + " AS TIMESTAMP)"
	v, sess := str(r.Visitor), str(r.Session)
	if r.Visitor == "" {
		v = sess
	}
	if r.Session == "" {
		// One session per visitor and day.
		sess = "concat(" + v + ", '-', date_format(" + ts + ", 'yyyyMMdd'))"
	}
	e := "'pageview'"
	if r.Event != "" {
		e = str(r.Event)
	}
	// The tracker's own beacons (web vitals, scroll, session_end) are no
	// action, as for a Ready table.
	noise := ""
	if r.Event != "" {
		noise = " AND coalesce(CAST(" + r.Event + " AS STRING), '') NOT IN (" + noiseList() + ")"
	}
	q := str(r.Properties)
	if b := baseType(propsType); r.Properties != "" && (b == "map" || b == "struct") {
		q = "to_json(" + r.Properties + ")"
	}
	idCol := r.Visitor
	if idCol == "" {
		idCol = r.Session
	}
	since := fmt.Sprintf("current_timestamp() - INTERVAL %d DAYS", EventExtractDays)
	return "SELECT '' AS d, " + v + " AS v, " + sess + " AS s,\n" +
		"  CAST(unix_timestamp(" + ts + ") AS BIGINT) AS t, " + e + " AS e, " + str(r.Page) + " AS p,\n" +
		"  " + str(r.Referrer) + " AS h, CAST(NULL AS STRING) AS c, CAST(NULL AS STRING) AS dv, " + q + " AS q,\n" +
		"  CAST(NULL AS STRING) AS l, " + str(r.Person) + " AS pn\n" +
		"FROM " + database + "." + table + "\n" +
		"WHERE " + ts + " >= " + since + " AND " + idCol + " IS NOT NULL" + noise + "\n" +
		"ORDER BY t DESC\n" + fmt.Sprintf("LIMIT %d", EventExtractRows+1)
}

// mappedRow is one row of a mapped table (the columns of
// segments.EventColumns): keyed ids, the page as its path, the referrer
// as its host. What the columns hold is the admin's choice (Vesa,
// 2026-12-07). The properties keep every key but a raw id. nil: no row.
func mappedRow(key []byte, r []string) []string {
	if len(r) < segments.MinEventColumns || r[1] == "" || r[2] == "" {
		return nil
	}
	raw := propsJSON(r[9])
	q := eventProps(raw, r[1], r[2], colAt(r, 11))
	// The person (ADR-041), keyed with the same key as the visitor, so
	// that a user's keyed id is the same on every browser and in the user
	// store. "" when it is the visitor itself: the anonymous rows.
	pn := ""
	if p := colAt(r, 11); p != "" && p != r[1] {
		pn = keyed(key, p)
	}
	return []string{"", keyed(key, r[1]), keyed(key, r[2]), r[3], r[4], refPath(r[5]), refHost(r[6]), "", "", q, browserLang("", raw), pn}
}

// propsJSON is a Properties value as a JSON object: a JSON object stays
// as it is, a URL query string ("a=1&b=2", a leading "?" allowed)
// becomes one, with the first value of each key.
func propsJSON(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" || strings.HasPrefix(raw, "{") {
		return raw
	}
	v, err := url.ParseQuery(strings.TrimPrefix(raw, "?"))
	if err != nil || len(v) == 0 {
		return ""
	}
	m := map[string]string{}
	for k, x := range v {
		if len(x) > 0 {
			m[k] = x[0]
		}
	}
	b, _ := json.Marshal(m)
	return string(b)
}

// refHost is the host of a referrer that may be a whole URL.
func refHost(h string) string {
	if strings.Contains(h, "://") {
		if u, err := url.Parse(h); err == nil {
			h = u.Host
		}
	}
	return hostOnly(h)
}

// refPath is the path of a page that may be a whole URL.
func refPath(p string) string {
	if strings.Contains(p, "://") {
		if u, err := url.Parse(p); err == nil {
			p = u.Path
		}
	}
	return pathOnly(p)
}
