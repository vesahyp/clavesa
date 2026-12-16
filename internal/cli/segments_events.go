package cli

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/vesahyp/clavesa/internal/segments"
	"github.com/vesahyp/clavesa/internal/service"
)

// The CLI half of the v2 segment builder (ADR-038, ADR-041; ADR-015
// parity with the Segments page): map a table's columns, list the event
// sources, and count a segment over visitors, sessions or people.

func newSegmentsMapCmd() *cobra.Command {
	var r service.SegmentRoles
	var usersTable, usersUser, usersPlan string
	var del, jsonOut bool
	cmd := &cobra.Command{
		Use:   "map <database.table>",
		Short: "Choose a table's columns for the Segments page (visitor, time, person, users...)",
		Long: `Save the column mapping of a table for the Segments page (ADR-038 point 1),
the same as Choose a table on the page. Visitor (or session) and time are
required. --person names the pipeline's person_id column, and --users-table
the app's user store (one row per user, with its user id and plan): both
turn on the people scope, where a signed-in user is one person on every
browser and every user of the store is counted, events or not (ADR-041).

The Mac builds the table's data on the next pipeline run or snapshot.

Examples:
  clavesa segments map clavesa_ws__traffic.events --visitor uid --session sid \
    --time event_ts --page path --event e --properties q --person person_id \
    --users-table clavesa_ws__traffic.dim_user --users-user user_id --users-plan plan
  clavesa segments map clavesa_ws__traffic.events --delete`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			svc, _, err := newService(cmd)
			if err != nil {
				return err
			}
			m := service.SegmentMapping{Table: args[0], Roles: r}
			if usersTable != "" || usersUser != "" || usersPlan != "" {
				m.Users = &service.SegmentUsers{Table: usersTable, User: usersUser, Plan: usersPlan}
			}
			out, err := svc.SaveSegmentMapping(cmd.Context(), m, del)
			if err != nil {
				return err
			}
			if jsonOut {
				return printJSON(os.Stdout, out)
			}
			if del {
				fmt.Printf("Removed the mapping of %s.\n", args[0])
				return nil
			}
			fmt.Printf("Mapped %s. Its segment data is built on the next run.\n", args[0])
			return nil
		},
	}
	f := cmd.Flags()
	f.StringVar(&r.Visitor, "visitor", "", "Visitor (browser) id column")
	f.StringVar(&r.Session, "session", "", "Session id column")
	f.StringVar(&r.Time, "time", "", "Time column (timestamp or date)")
	f.StringVar(&r.Page, "page", "", "Page path column")
	f.StringVar(&r.Referrer, "referrer", "", "Referrer column")
	f.StringVar(&r.Event, "event", "", "Event name column")
	f.StringVar(&r.Properties, "properties", "", "Event properties column (map, struct, JSON or query string)")
	f.StringVar(&r.Person, "person", "", "Person id column: the signed-in user where known, else the browser id (ADR-041)")
	f.StringVar(&usersTable, "users-table", "", "The app's user store, <database.table> (ADR-041)")
	f.StringVar(&usersUser, "users-user", "", "User id column of --users-table (the id the site passes to setAuthId)")
	f.StringVar(&usersPlan, "users-plan", "", "Plan column of --users-table")
	f.BoolVar(&del, "delete", false, "Remove the mapping")
	f.BoolVar(&jsonOut, "json", false, "Output as JSON")
	return cmd
}

func newSegmentsEventSourcesCmd() *cobra.Command {
	var jsonOut bool
	cmd := &cobra.Command{
		Use:   "event-sources",
		Short: "List the event sources of the Segments page, and whether each counts people",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			svc, _, err := newService(cmd)
			if err != nil {
				return err
			}
			list, err := svc.EventSources(cmd.Context())
			if err != nil {
				return err
			}
			if jsonOut {
				return printJSON(os.Stdout, list)
			}
			if len(list) == 0 {
				fmt.Println(`No event source. Add "segments": {} to clavesa.json and map a table (clavesa segments map).`)
			}
			for _, s := range list {
				scopes := "visitors"
				if s.People {
					scopes += ", people"
				}
				fmt.Printf("%s\t%s\t%s\n", s.Slug, s.Table, scopes)
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Output as JSON")
	return cmd
}

func newSegmentsCountCmd() *cobra.Command {
	var source, scope, start, end string
	var days int
	var defs []string
	var jsonOut bool
	cmd := &cobra.Command{
		Use:   "count",
		Short: "Count a segment of an event source (the Segments page's size)",
		Long: `Count one or two segments of an event source, as the Segments page does
(ADR-038). A segment is JSON: {"match": "all"|"any", "within": "",
"conditions": [...]}. Conditions: came_from, pages, event, attr (device,
country, language, plan), sequence, signed_in; any one can carry
"not": true. --scope people counts people: a person is a known user (a
user id on the events or in the app's user store), one person on every
browser. A browser that never signed in is a visitor and no person. People
in the range are the known users with an event in it; the users of the
app's user store with no visit in the range are counted apart, as "no
visit" (ADR-041).

Examples:
  clavesa segments count --source map-events --scope people --days 30 \
    --segment '{"conditions":[{"kind":"attr","field":"plan","values":["paid"]},{"kind":"signed_in","not":true}]}'`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if source == "" {
				return fmt.Errorf("--source is required (clavesa segments event-sources lists them)")
			}
			req := segments.EventRequest{Scope: scope, Days: days, Start: start, End: end}
			segs, err := parseSegmentDefs(defs)
			if err != nil {
				return err
			}
			req.Segments = segs
			svc, _, err := newService(cmd)
			if err != nil {
				return err
			}
			res, err := svc.QueryEventSegments(cmd.Context(), source, req)
			if err != nil {
				return err
			}
			if jsonOut {
				return printJSON(os.Stdout, res)
			}
			unit := res.Scope
			noVisit := func(n int) string {
				if n == 0 {
					return ""
				}
				return fmt.Sprintf("; not counted: %d with no visit in the range", n)
			}
			fmt.Printf("%s to %s: %d %s%s\n", res.Range.Start, res.Range.End, res.Total.Visitors, unit, noVisit(res.Total.NoVisit))
			for i, s := range res.Segments {
				fmt.Printf("segment %d: %d of %d %s (%s)%s\n", i+1, s.Visitors, res.Total.Visitors, unit, pct(s.Visitors, res.Total.Visitors), noVisit(s.NoVisit))
			}
			return nil
		},
	}
	f := cmd.Flags()
	f.StringVar(&source, "source", "", "Event source slug (clavesa segments event-sources)")
	f.StringVar(&scope, "scope", "visitors", "visitors, sessions or people")
	f.IntVar(&days, "days", 0, "Days ending at the newest day of the data (default 30)")
	f.StringVar(&start, "start", "", "First day, yyyy-mm-dd")
	f.StringVar(&end, "end", "", "Last day, yyyy-mm-dd")
	f.StringArrayVar(&defs, "segment", nil, "A segment, JSON or @file (repeatable, at most 2)")
	f.BoolVar(&jsonOut, "json", false, "Output as JSON")
	return cmd
}

// parseSegmentDefs reads --segment values: JSON, or @file.
func parseSegmentDefs(defs []string) ([]segments.EventSegment, error) {
	var out []segments.EventSegment
	for _, d := range defs {
		data := []byte(d)
		if rest, ok := strings.CutPrefix(d, "@"); ok {
			b, err := os.ReadFile(rest)
			if err != nil {
				return nil, err
			}
			data = b
		}
		var seg segments.EventSegment
		if err := json.Unmarshal(data, &seg); err != nil {
			return nil, fmt.Errorf("segment JSON: %w", err)
		}
		out = append(out, seg)
	}
	return out, nil
}
