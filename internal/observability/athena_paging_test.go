package observability

import (
	"context"
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/athena"
	athenatypes "github.com/aws/aws-sdk-go-v2/service/athena/types"
)

// pagingAthena answers a query of n data rows in pages of 1000, the header
// first, as Athena does.
type pagingAthena struct {
	n     int
	calls int
}

func (p *pagingAthena) StartQueryExecution(context.Context, *athena.StartQueryExecutionInput, ...func(*athena.Options)) (*athena.StartQueryExecutionOutput, error) {
	return &athena.StartQueryExecutionOutput{QueryExecutionId: aws.String("q")}, nil
}

func (p *pagingAthena) GetQueryExecution(context.Context, *athena.GetQueryExecutionInput, ...func(*athena.Options)) (*athena.GetQueryExecutionOutput, error) {
	return &athena.GetQueryExecutionOutput{QueryExecution: &athenatypes.QueryExecution{
		Status: &athenatypes.QueryExecutionStatus{State: athenatypes.QueryExecutionStateSucceeded},
	}}, nil
}

func (p *pagingAthena) GetQueryResults(_ context.Context, in *athena.GetQueryResultsInput, _ ...func(*athena.Options)) (*athena.GetQueryResultsOutput, error) {
	p.calls++
	start := 0
	if in.NextToken != nil {
		fmt.Sscan(*in.NextToken, &start)
	}
	total := p.n + 1 // with the header
	var rows []athenatypes.Row
	for i := start; i < total && i < start+1000; i++ {
		rows = append(rows, athenatypes.Row{Data: []athenatypes.Datum{{VarCharValue: aws.String(fmt.Sprint(i))}}})
	}
	out := &athena.GetQueryResultsOutput{ResultSet: &athenatypes.ResultSet{Rows: rows}}
	if start+1000 < total {
		out.NextToken = aws.String(fmt.Sprint(start + 1000))
	}
	return out, nil
}

// TestRunAthenaSelect_Pages: a select with a row limit pages past Athena's
// 1000-row page and reports truncation; without a limit one page is read.
func TestRunAthenaSelect_Pages(t *testing.T) {
	p := &pagingAthena{n: 2500}
	c := &CloudProvider{athena: p}
	rows, truncated, _, err := c.runAthenaSelect(context.Background(), "SELECT 1", 5000)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2500 || truncated || p.calls != 3 {
		t.Fatalf("rows=%d truncated=%v calls=%d, want 2500 false 3", len(rows), truncated, p.calls)
	}
	p = &pagingAthena{n: 2500}
	c = &CloudProvider{athena: p}
	rows, truncated, _, _ = c.runAthenaSelect(context.Background(), "SELECT 1", 1200)
	if len(rows) != 1200 || !truncated || p.calls != 2 {
		t.Fatalf("rows=%d truncated=%v calls=%d, want 1200 true 2", len(rows), truncated, p.calls)
	}
	p = &pagingAthena{n: 2500}
	if _, err := runAthenaQuery(context.Background(), p, "b", "wg", "SELECT 1"); err != nil || p.calls != 1 {
		t.Fatalf("no limit: calls=%d err=%v, want one page", p.calls, err)
	}
}
