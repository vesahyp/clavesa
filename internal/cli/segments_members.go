package cli

import (
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"

	"github.com/spf13/cobra"

	"github.com/vesahyp/clavesa/internal/segments"
)

// The member list of a segment (ADR-042), the CLI half of the member
// table on the Segments page (ADR-015).

func newSegmentsMembersCmd() *cobra.Command {
	var source, start, end, segDef string
	var days int
	var jsonOut, csvOut bool
	cmd := &cobra.Command{
		Use:   "members",
		Short: "List the known users who match a segment (the Segments page's member table)",
		Long: `List the members of a segment in the people scope (ADR-042): the known
users (a user id on the events or in the app's user store) who match the
segment's conditions, with the columns of the user store (email, plan, and
any other column but the user id), the last visit, and the visits
(sessions) in the range. The accounts of the user store with no visit in
the range match too: they come last, marked "no visit".

The segment is JSON, or @file; with none, every known user is listed.
--csv writes the columns of Download CSV on the page. The page lists
only the members with a visit, a page at a time, and its file holds at
most 5,000 of them; this command lists every member.

Examples:
  clavesa segments members --source map-events --days 30 \
    --segment '{"conditions":[{"kind":"attr","field":"plan","values":["paid"]}]}'
  clavesa segments members --source map-events --csv > members.csv`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if source == "" {
				return fmt.Errorf("--source is required (clavesa segments event-sources lists them)")
			}
			if jsonOut && csvOut {
				return fmt.Errorf("use --json or --csv, not both")
			}
			seg := segments.EventSegment{Conditions: []segments.EventCondition{}}
			if segDef != "" {
				segs, err := parseSegmentDefs([]string{segDef})
				if err != nil {
					return err
				}
				seg = segs[0]
			}
			svc, _, err := newService(cmd)
			if err != nil {
				return err
			}
			req := segments.EventRequest{Scope: "people", Members: true, AllMembers: true, Days: days, Start: start, End: end, Segments: []segments.EventSegment{seg}}
			res, err := svc.QueryEventSegments(cmd.Context(), source, req)
			if err != nil {
				return err
			}
			m := res.Segments[0].Members
			if m == nil {
				m = &segments.EventMembers{Columns: []string{}, Rows: []segments.Member{}}
			}
			switch {
			case jsonOut:
				return printJSON(os.Stdout, struct {
					Range       segments.Range         `json:"range"`
					SignInStart string                 `json:"sign_in_start,omitempty"`
					Members     *segments.EventMembers `json:"members"`
				}{res.Range, res.SignInStart, m})
			case csvOut:
				return WriteMembersCSV(os.Stdout, m)
			}
			fmt.Printf("%s to %s: %d members, %d %s\n", res.Range.Start, res.Range.End, len(m.Rows), res.Segments[0].NoVisit, res.NoVisitMeaning())
			tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
			for _, c := range m.Columns {
				fmt.Fprintf(tw, "%s\t", c)
			}
			fmt.Fprintln(tw, "last visit\tvisits\t")
			for _, r := range m.Rows {
				for _, f := range r.Fields {
					fmt.Fprintf(tw, "%s\t", f)
				}
				visits := strconv.Itoa(r.Visits)
				if r.NoVisit {
					visits = "no visit"
				}
				fmt.Fprintf(tw, "%s\t%s\t\n", dash(r.LastVisit), visits)
			}
			if err := tw.Flush(); err != nil {
				return err
			}
			return nil
		},
	}
	f := cmd.Flags()
	f.StringVar(&source, "source", "", "Event source slug (clavesa segments event-sources)")
	f.IntVar(&days, "days", 0, "Days ending at the newest day of the data (default 30)")
	f.StringVar(&start, "start", "", "First day, yyyy-mm-dd")
	f.StringVar(&end, "end", "", "Last day, yyyy-mm-dd")
	f.StringVar(&segDef, "segment", "", "The segment, JSON or @file (default: every known user)")
	f.BoolVar(&jsonOut, "json", false, "Output as JSON")
	f.BoolVar(&csvOut, "csv", false, "Output as CSV")
	return cmd
}

func dash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// WriteMembersCSV writes a member list as CSV: the user store's columns,
// then last_visit, visits, no_visit and id. The page's Download CSV
// writes the same header. A cell that a spreadsheet would read as a
// formula gets a ' in front (csvSafe).
func WriteMembersCSV(w io.Writer, m *segments.EventMembers) error {
	cw := csv.NewWriter(w)
	head := append(append([]string{}, m.Columns...), "last_visit", "visits", "no_visit", "id")
	for i, h := range head {
		head[i] = csvSafe(h)
	}
	if err := cw.Write(head); err != nil {
		return err
	}
	for _, r := range m.Rows {
		row := append(append([]string{}, r.Fields...), r.LastVisit, strconv.Itoa(r.Visits), strconv.FormatBool(r.NoVisit), r.ID)
		for i, v := range row {
			row[i] = csvSafe(v)
		}
		if err := cw.Write(row); err != nil {
			return err
		}
	}
	cw.Flush()
	return cw.Error()
}

// csvSafe puts a ' before a value that starts with =, +, - or @, so a
// spreadsheet shows it as text and never runs it as a formula. The
// user store's values come from the site's users (a name, an email).
func csvSafe(v string) string {
	if v != "" && strings.ContainsRune("=+-@", rune(v[0])) {
		return "'" + v
	}
	return v
}
