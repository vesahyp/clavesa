package service

// Event sources of a cloud workspace (ADR-038, update 2026-12-10). The
// hosted Lambda reads a Ready table (fact_events) through Athena with one
// fixed query per table: the SQL text holds no value from a request, only
// the table name from the workspace's own catalog listing, checked against
// [A-Za-z0-9_]+. The rows get the extract rules of the Mac path, and the
// in-memory engine counts them, so a cloud and a local workspace give the
// same answer to the same request.

import (
	"context"
	"crypto/rand"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/vesahyp/clavesa/internal/segments"
	"github.com/vesahyp/clavesa/internal/workspace"
)

// AthenaRows runs one SELECT on the workspace's warehouse and returns its
// rows as strings, at most max, and whether there were more. The hosted
// Lambda's runner keeps the guards of ADR-034 point 5 (scan budget, audit
// line); it is the only caller that runs these queries.
type AthenaRows func(ctx context.Context, sql string, max int) (rows [][]string, truncated bool, err error)

// CloudEventRows caps the rows of one cloud Ready table (newest kept):
// 50 Athena result pages of 1,000, read inside the load's time limit.
const CloudEventRows = 50_000

// readyAthenaSQL is the fixed Trino SQL of a Ready table on Athena, or ""
// when the table is not one. Only fact_events is read here: the other
// Ready table (events_typed) is a local workspace's. withProps selects
// the props column (a map), else NULL, which also keeps its bytes out of
// the scan. The range starts at a literal day, today (UTC) minus 90 days,
// so the text is the same all day and Athena can reuse its result; the
// day comes from the clock, never from a request.
func readyAthenaSQL(database, table string, withProps bool, today time.Time) string {
	if !safeName.MatchString(database) || table != "fact_events" {
		return ""
	}
	q := "CAST(NULL AS VARCHAR)"
	if withProps {
		q = "json_format(CAST(props AS JSON))"
	}
	since := today.UTC().Truncate(24*time.Hour).AddDate(0, 0, -EventExtractDays)
	return "SELECT website_domain AS d, canonical_user_id AS v, session_id AS s,\n" +
		"  CAST(to_unixtime(edge_time) AS BIGINT) AS t, event_type AS e, page_path AS p,\n" +
		"  session_referrer AS h, country AS c, device_type AS dv, " + q + " AS q\n" +
		"FROM \"" + database + "\".\"fact_events\"\n" +
		"WHERE event_date >= DATE '" + since.AddDate(0, 0, -1).Format("2006-01-02") + "'\n" +
		"  AND edge_time >= TIMESTAMP '" + since.Format("2006-01-02") + " 00:00:00 UTC'\n" +
		"  AND event_type NOT IN (" + noiseList() + ")\n" +
		"  AND canonical_user_id <> '' AND session_id <> ''\n" +
		"ORDER BY t DESC\n" +
		fmt.Sprintf("LIMIT %d", CloudEventRows+1)
}

// BuildCloudEventExtracts reads every Ready table of a cloud workspace
// with run and applies the extract rules. The ids are keyed with a
// random key of this process: the Lambda needs only their equality, and
// a keyed id that reached a response would match nothing.
func (s *Service) BuildCloudEventExtracts(ctx context.Context, run AthenaRows) ([]EventExtract, error) {
	if run == nil || s.catalogSnapshotFn == nil {
		return nil, nil
	}
	m, err := workspace.Load(s.workspace)
	if err != nil || m == nil {
		return nil, err
	}
	allow := map[string]bool{}
	if m.Segments != nil {
		for _, k := range m.Segments.PropsAllow {
			allow[k] = true
		}
	}
	body, refs, err := s.catalogSnapshotFn(ctx)
	if err != nil {
		return nil, fmt.Errorf("the tables of the workspace: %w", err)
	}
	cols := map[string]map[string]bool{}
	if cat, err := parseCatalog(body); err == nil {
		for _, t := range cat {
			c := map[string]bool{}
			for _, col := range t.Columns {
				c[strings.ToLower(col.Name)] = true
			}
			cols[t.Database+"."+t.Name] = c
		}
	}
	var out []EventExtract
	key := cloudKey()
	now := time.Now()
	for _, t := range refs {
		if s.systemDatabase(t.Database) || readyAthenaSQL(t.Database, t.Table, false, now) == "" {
			continue
		}
		withProps := len(allow) > 0 && cols[t.Database+"."+t.Table]["props"]
		rows, truncated, err := run(ctx, readyAthenaSQL(t.Database, t.Table, withProps, now), CloudEventRows)
		if err != nil {
			return nil, fmt.Errorf("segments: %s.%s: %w", t.Database, t.Table, err)
		}
		out = append(out, splitBySite(key, t.Database+"."+t.Table, t.Table, rows, truncated, allow)...)
	}
	return out, nil
}

// splitBySite makes one extract per site of a Ready table's rows
// (segments.EventColumns), with the extract rules applied.
func splitBySite(key []byte, fq, table string, rows [][]string, truncated bool, allow map[string]bool) []EventExtract {
	bySite := map[string]*EventExtract{}
	var order []string
	for _, r := range rows {
		if len(r) < len(segments.EventColumns) || r[1] == "" || r[2] == "" {
			continue
		}
		site := strings.ToLower(strings.TrimSpace(r[0]))
		x := bySite[site]
		if x == nil {
			x = &EventExtract{Key: sourceSlug(table, site), Title: site, Table: fq, Domain: site, Truncated: truncated}
			bySite[site] = x
			order = append(order, site)
		}
		x.Rows = append(x.Rows, []string{
			site, keyed(key, r[1]), keyed(key, r[2]), r[3], r[4],
			pathOnly(r[5]), hostOnly(r[6]), r[7], r[8], allowedProps(r[9], allow),
		})
	}
	sort.Strings(order)
	out := make([]EventExtract, 0, len(order))
	for _, site := range order {
		out = append(out, *bySite[site])
	}
	return out
}

var (
	processKey     []byte
	processKeyOnce sync.Once
)

func cloudKey() []byte {
	processKeyOnce.Do(func() {
		processKey = make([]byte, 32)
		if _, err := rand.Read(processKey); err != nil {
			panic(err) // crypto/rand does not fail on Linux or macOS
		}
	})
	return processKey
}
