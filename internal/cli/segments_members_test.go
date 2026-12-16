package cli

import (
	"bytes"
	"strings"
	"testing"

	"github.com/vesahyp/clavesa/internal/segments"
)

// A value that a spreadsheet would run as a formula is written as text.
func TestWriteMembersCSVFormulas(t *testing.T) {
	m := &segments.EventMembers{
		Columns: []string{"email", "name"},
		Rows: []segments.Member{
			{ID: "k1", Fields: []string{"a@example.com", "=HYPERLINK(\"x\")"}, LastVisit: "2026-12-01 10:00", Visits: 2},
			{ID: "k2", Fields: []string{"@SUM(A1)", "+1"}, NoVisit: true},
			{ID: "k3", Fields: []string{"-5", "Ann, B"}},
		},
	}
	var b bytes.Buffer
	if err := WriteMembersCSV(&b, m); err != nil {
		t.Fatal(err)
	}
	want := "email,name,last_visit,visits,no_visit,id\n" +
		"a@example.com,\"'=HYPERLINK(\"\"x\"\")\",2026-12-01 10:00,2,false,k1\n" +
		"'@SUM(A1),'+1,,0,true,k2\n" +
		"'-5,\"Ann, B\",,0,false,k3\n"
	if got := b.String(); got != want {
		t.Errorf("CSV:\n%s\nwant:\n%s", got, want)
	}
	if strings.Contains(b.String(), ",=") {
		t.Error("a formula left unguarded")
	}
}
