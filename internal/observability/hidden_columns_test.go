package observability

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/athena"
	athenatypes "github.com/aws/aws-sdk-go-v2/service/athena/types"
)

// hidingAthena fails a query that names a hidden column the way Athena
// does for a column the table does not have, and records each query.
type hidingAthena struct {
	hidden  []string
	queries []string
}

func (h *hidingAthena) StartQueryExecution(_ context.Context, in *athena.StartQueryExecutionInput, _ ...func(*athena.Options)) (*athena.StartQueryExecutionOutput, error) {
	sql := aws.ToString(in.QueryString)
	h.queries = append(h.queries, sql)
	for _, c := range h.hidden {
		if strings.Contains(sql, "\n  "+c+",") || strings.Contains(sql, "\n  "+c+"\nFROM") {
			return nil, errors.New("COLUMN_NOT_FOUND: line 12:3: Column '" + c + "' cannot be resolved")
		}
	}
	return &athena.StartQueryExecutionOutput{QueryExecutionId: aws.String("q")}, nil
}

func (h *hidingAthena) GetQueryExecution(context.Context, *athena.GetQueryExecutionInput, ...func(*athena.Options)) (*athena.GetQueryExecutionOutput, error) {
	return &athena.GetQueryExecutionOutput{QueryExecution: &athenatypes.QueryExecution{
		Status: &athenatypes.QueryExecutionStatus{State: athenatypes.QueryExecutionStateSucceeded},
	}}, nil
}

func (h *hidingAthena) GetQueryResults(context.Context, *athena.GetQueryResultsInput, ...func(*athena.Options)) (*athena.GetQueryResultsOutput, error) {
	return &athena.GetQueryResultsOutput{ResultSet: &athenatypes.ResultSet{}}, nil
}

// TestRunQueriesWithoutHiddenColumns: Lake Formation column tags hide
// error_msg from the hosted reader, and the run history still loads,
// with error_msg read as NULL.
func TestRunQueriesWithoutHiddenColumns(t *testing.T) {
	ctx := context.Background()
	// The heap columns are missing on a node_runs table no runner v2.28+
	// has written to; they read as NULL the same way.
	h := &hidingAthena{hidden: []string{"error_msg", "timing", "heap_old_after_gc_mb", "heap_committed_mb", "heap_max_mb"}}
	c := NewCloudProvider(h, "bucket", nil, nil)
	if _, err := c.NodeRuns(ctx, NodeRunsQuery{PipelineName: "taxi", Database: "sys__pipelines", Limit: 10}); err != nil {
		t.Fatalf("node runs: %v", err)
	}
	last := h.queries[len(h.queries)-1]
	if !strings.Contains(last, "CAST(NULL AS varchar) AS error_msg,") || !strings.Contains(last, "CAST(NULL AS varchar) AS timing,") ||
		!strings.Contains(last, "CAST(NULL AS varchar) AS heap_old_after_gc_mb,") || !strings.Contains(last, "CAST(NULL AS varchar) AS heap_max_mb\nFROM") {
		t.Errorf("node runs: last query keeps a hidden column:\n%s", last)
	}
	h.queries = nil
	if _, err := c.Runs(ctx, RunsQuery{PipelineName: "taxi", Database: "sys__pipelines", Limit: 10}); err != nil {
		t.Fatalf("runs: %v", err)
	}
	if last := h.queries[len(h.queries)-1]; !strings.Contains(last, "CAST(NULL AS varchar) AS error_msg\nFROM") {
		t.Errorf("runs: last query keeps error_msg:\n%s", last)
	}
	// Another error is not retried.
	h.hidden = nil
	c2 := NewCloudProvider(&failAthena{}, "bucket", nil, nil)
	if _, err := c2.Runs(ctx, RunsQuery{PipelineName: "taxi", Database: "sys__pipelines", Limit: 10}); err == nil {
		t.Error("an access error must not pass as a hidden column")
	}
}

// TestMissingColumnsRemembered: the hosted daily refresh of a workspace
// whose node_runs table predates the heap columns timed out (2026-11-24
// to 26), because every pipeline paid one failed Athena query per missing
// column. The provider learns them once per table, probes again after
// missingColumnTTL, and does not carry them to another table.
func TestMissingColumnsRemembered(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 26, 5, 0, 0, 0, time.UTC)
	h := &hidingAthena{hidden: []string{"heap_old_after_gc_mb", "heap_committed_mb", "heap_max_mb"}}
	c := NewCloudProvider(h, "bucket", nil, nil)
	c.clock = func() time.Time { return now }
	nodeRuns := func(pipeline, db string) {
		t.Helper()
		if _, err := c.NodeRuns(ctx, NodeRunsQuery{PipelineName: pipeline, Database: db, Limit: 10}); err != nil {
			t.Fatalf("node runs %s: %v", pipeline, err)
		}
	}
	nodeRuns("bronze", "sys__pipelines")
	if len(h.queries) != 4 {
		t.Fatalf("first read: %d queries, want 4 (3 missing columns, then the read)", len(h.queries))
	}
	h.queries = nil
	nodeRuns("gold", "sys__pipelines")
	if len(h.queries) != 1 {
		t.Errorf("second pipeline, same table: %d queries, want 1", len(h.queries))
	}
	h.queries = nil
	nodeRuns("gold", "other__pipelines")
	if len(h.queries) != 4 {
		t.Errorf("another table: %d queries, want 4 (it is probed itself)", len(h.queries))
	}
	// The table gained the columns; after the TTL they are read again.
	h.hidden = nil
	now = now.Add(missingColumnTTL + time.Minute)
	h.queries = nil
	nodeRuns("gold", "sys__pipelines")
	if len(h.queries) != 1 || strings.Contains(h.queries[0], "CAST(NULL AS varchar) AS heap_max_mb") {
		t.Errorf("after the TTL the heap columns must be read again: %q", h.queries)
	}
}

type failAthena struct{ hidingAthena }

func (f *failAthena) StartQueryExecution(context.Context, *athena.StartQueryExecutionInput, ...func(*athena.Options)) (*athena.StartQueryExecutionOutput, error) {
	return nil, errors.New("AccessDeniedException")
}
