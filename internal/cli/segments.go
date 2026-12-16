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

// newSegmentsCmd implements `clavesa segments`, the CLI half of the
// segment builder (ADR-037, ADR-015 parity with the Segments page).
func newSegmentsCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "segments",
		Short: "Size segments of a dashboard's sessions, and keep saved segments",
		Long: `Size segments over the sessions dataset a dashboard names in its
"segments" block (ADR-037), and keep saved segments.

A segment is JSON: {"match": "all"|"any", "conditions": [...]}. A condition
is {"field", "op", "values"} or a nested group {"match", "conditions"}.
Fields: source, referrer, landing_page, page, country, device, browser,
visitor_type (new|returning), visits (the visitor's sessions in the range).
Ops: is, is_not, contains, not_contains, starts_with; gte, lte, is for visits.

Saved segments live in .clavesa/segments/<dashboard>.json.

Examples:
  clavesa segments sources
  clavesa segments query heineli --segment '{"match":"all","conditions":[{"field":"device","op":"is","values":["mobile"]}]}'
  clavesa segments query heineli --saved --start 2026-11-01 --end 2026-11-30 --json
  clavesa segments save heineli "Mobile" --segment '{"match":"all","conditions":[{"field":"device","op":"is","values":["mobile"]}]}'
  clavesa segments list heineli
  clavesa segments delete heineli "Mobile"`,
		RunE: requireSubcommand(),
	}
	cmd.AddCommand(newSegmentsSourcesCmd(), newSegmentsQueryCmd(), newSegmentsListCmd(), newSegmentsSaveCmd(), newSegmentsDeleteCmd(),
		newSegmentsMapCmd(), newSegmentsEventSourcesCmd(), newSegmentsCountCmd(), newSegmentsMembersCmd())
	return cmd
}

// readSegmentArg reads a definition: inline JSON, or @file.
func readSegmentArg(s string) (segments.Definition, error) {
	var d segments.Definition
	data := []byte(s)
	if rest, ok := strings.CutPrefix(s, "@"); ok {
		b, err := os.ReadFile(rest)
		if err != nil {
			return d, err
		}
		data = b
	}
	if err := json.Unmarshal(data, &d); err != nil {
		return d, fmt.Errorf("segment JSON: %w", err)
	}
	return d, d.Validate()
}

func newSegmentsSourcesCmd() *cobra.Command {
	var jsonOut bool
	cmd := &cobra.Command{
		Use:   "sources",
		Short: "List the dashboards that have a segment source",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			svc, _, err := newService(cmd)
			if err != nil {
				return err
			}
			list, err := svc.SegmentSources(cmd.Context())
			if err != nil {
				return err
			}
			if jsonOut {
				return printJSON(os.Stdout, list)
			}
			if len(list) == 0 {
				fmt.Println("No segment source. Add a \"segments\" block to a dashboard spec (ADR-037).")
			}
			for _, s := range list {
				fmt.Printf("%s\t%s\n", s.Slug, s.Title)
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Output as JSON")
	return cmd
}

func newSegmentsQueryCmd() *cobra.Command {
	var jsonOut, saved, detail bool
	var start, end string
	var defs []string
	cmd := &cobra.Command{
		Use:   "query <dashboard>",
		Short: "Count the sessions and visitors of segments",
		Long: `Count the sessions and visitors of segments (--segment, at most 2,
inline JSON or @file; --saved adds every saved segment) in a
range of days (--start, --end, inclusive; default the last 30 days of the
data). With no segment it prints the totals.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			req := segments.Request{Start: start, End: end, Detail: detail}
			for i, s := range defs {
				d, err := readSegmentArg(s)
				if err != nil {
					return err
				}
				if d.Name == "" {
					d.Name = fmt.Sprintf("segment %d", i+1)
				}
				req.Segments = append(req.Segments, d)
			}
			svc, _, err := newService(cmd)
			if err != nil {
				return err
			}
			req.Saved = saved
			res, err := svc.QuerySegments(cmd.Context(), args[0], req)
			if err != nil {
				return dashboardNotFoundHint(err, args[0])
			}
			if jsonOut {
				return printJSON(os.Stdout, res)
			}
			fmt.Printf("%s to %s: %d sessions, %d visitors\n", res.Range.Start, res.Range.End, res.Total.Sessions, res.Total.Visitors)
			for _, s := range res.Segments {
				fmt.Printf("  %s: %d sessions (%s), %d visitors (%s)\n", s.Name,
					s.Sessions, pct(s.Sessions, res.Total.Sessions), s.Visitors, pct(s.Visitors, res.Total.Visitors))
			}
			for _, n := range res.Notes {
				fmt.Println("note:", n)
			}
			return nil
		},
	}
	cmd.Flags().StringArrayVar(&defs, "segment", nil, "A segment definition, JSON or @file (repeatable, at most 2)")
	cmd.Flags().BoolVar(&saved, "saved", false, "Also count every saved segment of the dashboard")
	cmd.Flags().StringVar(&start, "start", "", "First day, yyyy-mm-dd")
	cmd.Flags().StringVar(&end, "end", "", "Last day, yyyy-mm-dd")
	cmd.Flags().BoolVar(&detail, "detail", false, "Add the top pages, sources and countries of each segment (with --json)")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Output as JSON")
	return cmd
}

func pct(n, of int) string {
	if of == 0 {
		return "0%"
	}
	return fmt.Sprintf("%.1f%%", 100*float64(n)/float64(of))
}

func newSegmentsListCmd() *cobra.Command {
	var jsonOut bool
	cmd := &cobra.Command{
		Use:   "list <dashboard>",
		Short: "List the saved segments of a dashboard",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			svc, _, err := newService(cmd)
			if err != nil {
				return err
			}
			list, err := svc.ListSavedSegments(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			if jsonOut {
				return printJSON(os.Stdout, list)
			}
			for _, s := range list {
				b, _ := json.Marshal(s.Definition)
				fmt.Printf("%s\t%s\n", s.Name, b)
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Output as JSON")
	return cmd
}

func newSegmentsSaveCmd() *cobra.Command {
	var def string
	cmd := &cobra.Command{
		Use:   "save <dashboard> <name>",
		Short: "Save a segment by name (replaces one of the same name)",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			d, err := readSegmentArg(def)
			if err != nil {
				return err
			}
			svc, _, err := newService(cmd)
			if err != nil {
				return err
			}
			if _, err := svc.SaveSegment(cmd.Context(), args[0], service.SavedSegment{Name: args[1], Definition: d}); err != nil {
				return dashboardNotFoundHint(err, args[0])
			}
			fmt.Printf("Saved segment %q of %s\n", args[1], args[0])
			return nil
		},
	}
	cmd.Flags().StringVar(&def, "segment", "", "The segment definition, JSON or @file")
	_ = cmd.MarkFlagRequired("segment")
	return cmd
}

func newSegmentsDeleteCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "delete <dashboard> <name>",
		Short: "Delete a saved segment",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			svc, _, err := newService(cmd)
			if err != nil {
				return err
			}
			if _, err := svc.DeleteSegment(cmd.Context(), args[0], args[1]); err != nil {
				return err
			}
			fmt.Printf("Deleted segment %q of %s\n", args[1], args[0])
			return nil
		},
	}
}
