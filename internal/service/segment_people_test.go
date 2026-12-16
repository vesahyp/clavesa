package service

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/vesahyp/clavesa/internal/segments"
)

// ADR-041: a mapped table's person column is keyed with the visitor's
// key, so user A has the same keyed id on every browser and in the user
// store; a row whose person is its own browser id has no person.
func TestMappedRowPerson(t *testing.T) {
	k := []byte(strings.Repeat("k", 32))
	row := func(uid, pn string) []string {
		return []string{"", uid, "s1", "100", "auth", "/app", "", "", "", `{"aid":"user-A","name":"x"}`, "", pn}
	}
	a1 := mappedRow(k, row("browser-1", "user-A"))
	a2 := mappedRow(k, row("browser-2", "user-A"))
	anon := mappedRow(k, row("browser-3", "browser-3"))
	if a1[11] == "" || a1[11] != a2[11] || a1[11] != keyed(k, "user-A") {
		t.Errorf("person not keyed alike: %q %q", a1[11], a2[11])
	}
	if anon[11] != "" {
		t.Errorf("anonymous row has a person: %q", anon[11])
	}
	if strings.Contains(strings.Join(a1, "|"), "user-A") {
		t.Errorf("raw user id left in the row: %v", a1)
	}
	// A row from a mapping with no person role (ten columns).
	if r := mappedRow(k, row("browser-1", "")[:10]); r == nil || r[11] != "" {
		t.Errorf("short row: %v", r)
	}
}

func TestMappedExtractSQLPerson(t *testing.T) {
	sql := mappedExtractSQL("db", "events", SegmentRoles{Visitor: "uid", Session: "sid", Time: "event_ts", Person: "person_id"}, "")
	if !strings.Contains(sql, "CAST(person_id AS STRING) AS pn") || !strings.Contains(sql, "AS l, ") {
		t.Errorf("no pn column:\n%s", sql)
	}
	if mappedExtractSQL("db", "events", SegmentRoles{Visitor: "uid", Time: "t", Person: "p; DROP"}, "") != "" {
		t.Error("unsafe person column passed")
	}
	if !strings.Contains(mappedExtractSQL("db", "events", SegmentRoles{Visitor: "uid", Time: "t"}, ""), "CAST(NULL AS STRING) AS pn") {
		t.Error("no null pn without a person role")
	}
}

func TestUsersExtractSQL(t *testing.T) {
	got := usersExtractSQL(SegmentUsers{Table: "db.dim_user", User: "user_id", Plan: "plan"})
	if !strings.HasPrefix(got, "SELECT CAST(user_id AS STRING) AS u, CAST(plan AS STRING) AS plan\nFROM db.dim_user\n") {
		t.Errorf("users SQL:\n%s", got)
	}
	for _, bad := range []SegmentUsers{
		{Table: "db.dim_user", User: "user_id; DROP"},
		{Table: "db.dim user", User: "user_id"},
		{Table: "dim_user", User: "user_id"},
		{Table: "db.dim_user", User: "user_id", Plan: "plan)"},
	} {
		if usersExtractSQL(bad) != "" {
			t.Errorf("unsafe users passed: %+v", bad)
		}
	}
	if !strings.Contains(usersExtractSQL(SegmentUsers{Table: "db.u", User: "id"}), "CAST(NULL AS STRING) AS plan") {
		t.Error("no null plan without a plan column")
	}
}

func TestValidateUsers(t *testing.T) {
	s := &Service{}
	cat := []catalogEntry{{Database: "db", Name: "dim_user", Columns: []SegmentColumn{{Name: "user_id", Type: "string"}, {Name: "plan", Type: "string"}}}}
	if err := s.validateUsers(&SegmentUsers{Table: "db.dim_user", User: "user_id", Plan: "plan"}, cat); err != nil {
		t.Errorf("valid users refused: %v", err)
	}
	for _, bad := range []SegmentUsers{
		{Table: "db.other", User: "user_id"},
		{Table: "db.dim_user", User: ""},
		{Table: "db.dim_user", User: "email"},
		{Table: "db.dim_user", User: "user_id", Plan: "tier"},
	} {
		if s.validateUsers(&bad, cat) == nil {
			t.Errorf("bad users passed: %+v", bad)
		}
	}
	if got := suggestUsers(cat, "db"); got == nil || got.User != "user_id" || got.Plan != "plan" {
		t.Errorf("suggestUsers: %+v", got)
	}
	if suggestUsers(cat, "other") != nil {
		t.Error("suggestUsers found a table of another database")
	}
	if r := suggestRoles([]SegmentColumn{{Name: "uid", Type: "string"}, {Name: "person_id", Type: "string"}, {Name: "event_ts", Type: "timestamp"}}); r.Person != "person_id" {
		t.Errorf("suggest person: %+v", r)
	}
}

// The packed extract keeps the person and the users; a row with no
// person stays nine indexes long, and a reader from before ADR-041
// ([9]int64 rows, no users) still reads it.
func TestPackedPeople(t *testing.T) {
	x := EventExtract{Key: "map-events", Title: "events", Table: "db.events", Rows: [][]string{
		{"", "v1", "s1", "200", "auth", "/app", "", "", "", "", "fi-FI", "pA"},
		{"", "v2", "s2", "100", "pageview", "/", "", "", "", "", "", ""},
	}, Users: [][2]string{{"pA", "paid"}, {"pC", "paid"}, {"pB", "free"}}}
	b, err := json.Marshal(x)
	if err != nil {
		t.Fatal(err)
	}
	var back EventExtract
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatal(err)
	}
	if len(back.Rows) != 2 || back.Rows[0][11] != "pA" || len(back.Rows[1]) != 11 {
		t.Errorf("rows: %v", back.Rows)
	}
	if len(back.Users) != 3 || back.Users[1] != [2]string{"pC", "paid"} {
		t.Errorf("users: %v", back.Users)
	}
	var raw struct {
		Rows [][]int64 `json:"rows"`
	}
	_ = json.Unmarshal(b, &raw)
	if len(raw.Rows[0]) != 10 || len(raw.Rows[1]) != 9 {
		t.Errorf("row lengths %d and %d, want 10 and 9", len(raw.Rows[0]), len(raw.Rows[1]))
	}
	var old struct {
		Rows [][9]int64 `json:"rows"`
	}
	if err := json.Unmarshal(b, &old); err != nil || len(old.Rows) != 2 {
		t.Errorf("an old reader: %v, %d rows", err, len(old.Rows))
	}
	e, _, ok := segments.ParseEventRow(back.Rows[0])
	if !ok || e.Pn != "pA" {
		t.Errorf("parsed: %+v", e)
	}
}

// ADR-042: the member list's fields are every column of the user store
// but the user id, read with the users and packed beside them.
func TestUserFields(t *testing.T) {
	u := SegmentUsers{Table: "db.dim_user", User: "user_id", Plan: "plan"}
	cat := []catalogEntry{{Database: "db", Name: "dim_user", Columns: []SegmentColumn{
		{Name: "user_id"}, {Name: "email"}, {Name: "plan"}, {Name: "bad name"}, {Name: "plan_since"},
	}}}
	cols := userFieldColumns(u, cat)
	if strings.Join(cols, ",") != "email,plan,plan_since" {
		t.Fatalf("columns %v", cols)
	}
	sql := usersExtractSQL(u, cols...)
	if !strings.HasPrefix(sql, "SELECT CAST(user_id AS STRING) AS u, CAST(plan AS STRING) AS plan, CAST(email AS STRING) AS f0, CAST(plan AS STRING) AS f1, CAST(plan_since AS STRING) AS f2\nFROM db.dim_user\n") {
		t.Errorf("users SQL:\n%s", sql)
	}
	if usersExtractSQL(u, "email; DROP") != "" {
		t.Error("unsafe field passed")
	}

	k := []byte(strings.Repeat("k", 32))
	users, fields := usersFromRows(k, [][]string{
		{"user-A", "paid", " a@example.com ", "paid", "2026-11-01"},
		{"user-A", "free", "dup@example.com", "free", ""},
		{"", "paid", "x", "", ""},
		{"user-B", "free", "b@example.com"},
	}, 3)
	if len(users) != 2 || users[0][0] != keyed(k, "user-A") || fields[0][0] != "a@example.com" {
		t.Errorf("users %v fields %v", users, fields)
	}
	if fields[1][0] != "b@example.com" || fields[1][2] != "" {
		t.Errorf("short row: %v", fields[1])
	}

	x := EventExtract{Key: "map-events", Users: users, UserCols: cols, UserFields: fields}
	b, err := json.Marshal(x)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "user-A") {
		t.Errorf("raw user id in the packed extract: %s", b)
	}
	var back EventExtract
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatal(err)
	}
	if strings.Join(back.UserCols, ",") != "email,plan,plan_since" || len(back.UserFields) != 2 || back.UserFields[0][2] != "2026-11-01" || back.UserFields[1][0] != "b@example.com" {
		t.Errorf("round trip: %v %v", back.UserCols, back.UserFields)
	}
	// Fields that do not fit the users are dropped whole.
	var p map[string]any
	_ = json.Unmarshal(b, &p)
	p["user_fields"] = []int{1, 2}
	b2, _ := json.Marshal(p)
	var bad EventExtract
	if err := json.Unmarshal(b2, &bad); err != nil || bad.UserCols != nil || bad.UserFields != nil || len(bad.Users) != 2 {
		t.Errorf("misfit fields: %v %v %v", err, bad.UserCols, bad.UserFields)
	}
}
