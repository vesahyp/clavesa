package hosted

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/athena"
	athenatypes "github.com/aws/aws-sdk-go-v2/service/athena/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// memObjects is an S3 bucket in memory with conditional puts.
type memObjects struct {
	mu   sync.Mutex
	objs map[string][]byte
	gen  map[string]int
}

type statusErr int

func (e statusErr) Error() string       { return fmt.Sprintf("status %d", int(e)) }
func (e statusErr) HTTPStatusCode() int { return int(e) }

func newMemObjects() *memObjects {
	return &memObjects{objs: map[string][]byte{}, gen: map[string]int{}}
}

func (m *memObjects) GetObject(_ context.Context, in *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.objs[aws.ToString(in.Key)]
	if !ok {
		return nil, &s3types.NoSuchKey{}
	}
	return &s3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(b)), ETag: aws.String(fmt.Sprint(m.gen[aws.ToString(in.Key)]))}, nil
}

func (m *memObjects) PutObject(_ context.Context, in *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := aws.ToString(in.Key)
	_, exists := m.objs[k]
	if aws.ToString(in.IfNoneMatch) == "*" && exists {
		return nil, statusErr(http.StatusPreconditionFailed)
	}
	if in.IfMatch != nil && (!exists || aws.ToString(in.IfMatch) != fmt.Sprint(m.gen[k])) {
		return nil, statusErr(http.StatusPreconditionFailed)
	}
	b, _ := io.ReadAll(in.Body)
	m.objs[k] = b
	m.gen[k]++
	return &s3.PutObjectOutput{ETag: aws.String(fmt.Sprint(m.gen[k]))}, nil
}

func (m *memObjects) keys(prefix string) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []string
	for k := range m.objs {
		if strings.HasPrefix(k, prefix) {
			out = append(out, k)
		}
	}
	return out
}

// fakeAthena answers every query with rows, scanning scanned bytes. A
// query runs for run (0: done at once); hang keeps it running until
// stopped. It records the most queries running at once.
type fakeAthena struct {
	mu      sync.Mutex
	sqls    []string
	groups  []string
	scanned int64
	reused  bool
	state   athenatypes.QueryExecutionState
	rows    int
	run     time.Duration
	hang    bool
	started map[string]time.Time
	stopped map[string]bool
	maxLive int
}

func (f *fakeAthena) live(now time.Time) int {
	n := 0
	for id, t := range f.started {
		if !f.stopped[id] && (f.hang || now.Sub(t) < f.run) {
			n++
		}
	}
	return n
}

func (f *fakeAthena) StartQueryExecution(_ context.Context, in *athena.StartQueryExecutionInput, _ ...func(*athena.Options)) (*athena.StartQueryExecutionOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sqls = append(f.sqls, aws.ToString(in.QueryString))
	f.groups = append(f.groups, aws.ToString(in.WorkGroup))
	id := fmt.Sprintf("q%d", len(f.sqls))
	if f.started == nil {
		f.started, f.stopped = map[string]time.Time{}, map[string]bool{}
	}
	f.started[id] = time.Now()
	if n := f.live(time.Now()); n > f.maxLive {
		f.maxLive = n
	}
	return &athena.StartQueryExecutionOutput{QueryExecutionId: aws.String(id)}, nil
}

func (f *fakeAthena) StopQueryExecution(_ context.Context, in *athena.StopQueryExecutionInput, _ ...func(*athena.Options)) (*athena.StopQueryExecutionOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stopped[aws.ToString(in.QueryExecutionId)] = true
	return &athena.StopQueryExecutionOutput{}, nil
}

func (f *fakeAthena) GetQueryExecution(_ context.Context, in *athena.GetQueryExecutionInput, _ ...func(*athena.Options)) (*athena.GetQueryExecutionOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	id := aws.ToString(in.QueryExecutionId)
	st := f.state
	if st == "" {
		st = athenatypes.QueryExecutionStateSucceeded
	}
	if f.stopped[id] {
		st = athenatypes.QueryExecutionStateCancelled
	} else if f.hang || time.Since(f.started[id]) < f.run {
		st = athenatypes.QueryExecutionStateRunning
	}
	return &athena.GetQueryExecutionOutput{QueryExecution: &athenatypes.QueryExecution{
		Status: &athenatypes.QueryExecutionStatus{State: st, StateChangeReason: aws.String("boom")},
		Statistics: &athenatypes.QueryExecutionStatistics{
			DataScannedInBytes:     aws.Int64(f.scanned),
			ResultReuseInformation: &athenatypes.ResultReuseInformation{ReusedPreviousResult: f.reused},
		},
	}}, nil
}

func (f *fakeAthena) GetQueryResults(_ context.Context, in *athena.GetQueryResultsInput, _ ...func(*athena.Options)) (*athena.GetQueryResultsOutput, error) {
	// Two pages: the header and half the rows, then the rest.
	half := f.rows / 2
	mk := func(from, to int) []athenatypes.Row {
		var rs []athenatypes.Row
		for i := from; i < to; i++ {
			rs = append(rs, athenatypes.Row{Data: []athenatypes.Datum{{VarCharValue: aws.String(fmt.Sprint(i))}, {}}})
		}
		return rs
	}
	if in.NextToken == nil {
		rows := append([]athenatypes.Row{{Data: []athenatypes.Datum{{VarCharValue: aws.String("d")}, {VarCharValue: aws.String("v")}}}}, mk(0, half)...)
		return &athena.GetQueryResultsOutput{ResultSet: &athenatypes.ResultSet{Rows: rows}, NextToken: aws.String("p2")}, nil
	}
	return &athena.GetQueryResultsOutput{ResultSet: &athenatypes.ResultSet{Rows: mk(half, f.rows)}}, nil
}

func testRunner(a *fakeAthena, data *memObjects) *SegmentAthena {
	return &SegmentAthena{
		Athena: a, WorkGroup: "clavesa-ui-web", Data: data, Bucket: "b", Workspace: "web",
		now:  func() time.Time { return time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC) },
		poll: time.Millisecond,
	}
}

func TestSegmentAthenaRowsAuditAndBudget(t *testing.T) {
	a := &fakeAthena{scanned: 107_311, rows: 5}
	data := newMemObjects()
	r := testRunner(a, data)
	ctx := withViewer(context.Background(), viewerFromClaims(map[string]string{"cognito:groups": "[all]", "username": "check-user"}))
	rows, trunc, err := r.Rows(ctx, "SELECT 1", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 5 || trunc || rows[0][0] != "0" || rows[4][0] != "4" || rows[0][1] != "" {
		t.Fatalf("rows %v truncated %v", rows, trunc)
	}
	if a.groups[0] != "clavesa-ui-web" {
		t.Errorf("workgroup %q", a.groups[0])
	}
	// The audit line.
	keys := data.keys("segments/web/athena/audit/2026-12-10/")
	if len(keys) != 1 {
		t.Fatalf("audit lines: %v", keys)
	}
	var line segmentAudit
	_ = json.Unmarshal(data.objs[keys[0]], &line)
	if line.Who != "check-user" || line.Workspace != "web" || line.QueryID != "q1" || line.Scanned != 107_311 ||
		line.Billed != athenaMinBilled || line.State != "SUCCEEDED" || len(line.SQLHash) != 64 {
		t.Errorf("audit line %+v", line)
	}
	// The budget: 10 MB billed for one query.
	var used segmentBudget
	_ = json.Unmarshal(data.objs["segments/web/athena/budget/2026-12-10.json"], &used)
	if used.Bytes != athenaMinBilled || used.Queries != 1 {
		t.Errorf("budget %+v", used)
	}
	// Truncated at max.
	if rows, trunc, _ := r.Rows(ctx, "SELECT 1", 3); len(rows) != 3 || !trunc {
		t.Errorf("max 3: %d rows, truncated %v", len(rows), trunc)
	}
	// A reused result bills nothing.
	a.reused = true
	if _, _, err := r.Rows(ctx, "SELECT 1", 10); err != nil {
		t.Fatal(err)
	}
	_ = json.Unmarshal(data.objs["segments/web/athena/budget/2026-12-10.json"], &used)
	if used.Bytes != 2*athenaMinBilled || used.Queries != 3 {
		t.Errorf("budget after a reused result %+v", used)
	}
}

func TestSegmentAthenaBudgetRefuses(t *testing.T) {
	a := &fakeAthena{scanned: 1 << 30, rows: 1}
	data := newMemObjects()
	r := testRunner(a, data)
	old := SegmentAthenaBudget
	SegmentAthenaBudget = 1 << 30
	t.Cleanup(func() { SegmentAthenaBudget = old })
	if _, _, err := r.Rows(context.Background(), "SELECT 1", 10); err != nil {
		t.Fatal(err)
	}
	_, _, err := r.Rows(context.Background(), "SELECT 1", 10)
	if !errors.Is(err, ErrSegmentBudget) || len(a.sqls) != 1 {
		t.Fatalf("second load: %v, %d queries", err, len(a.sqls))
	}
	// The next day starts again.
	r.now = func() time.Time { return time.Date(2026, 12, 11, 0, 0, 1, 0, time.UTC) }
	if _, _, err := r.Rows(context.Background(), "SELECT 1", 10); err != nil {
		t.Fatalf("next day: %v", err)
	}
	// A broken budget object counts as used up.
	data.objs["segments/web/athena/budget/2026-12-11.json"] = []byte("{")
	if _, _, err := r.Rows(context.Background(), "SELECT 1", 10); !errors.Is(err, ErrSegmentBudget) {
		t.Fatalf("broken budget: %v", err)
	}
}

func TestSegmentAthenaFailedQueryIsRecorded(t *testing.T) {
	a := &fakeAthena{scanned: 50_000_000, state: athenatypes.QueryExecutionStateFailed}
	data := newMemObjects()
	_, _, err := testRunner(a, data).Rows(context.Background(), "SELECT 1", 10)
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("err %v", err)
	}
	var used segmentBudget
	_ = json.Unmarshal(data.objs["segments/web/athena/budget/2026-12-10.json"], &used)
	if used.Bytes != 50_000_000 || len(data.keys("segments/web/athena/audit/")) != 1 {
		t.Errorf("a failed query is billed and audited too: %+v", used)
	}
}

func TestSegmentAthenaFailsClosed(t *testing.T) {
	for _, r := range []*SegmentAthena{nil, {Athena: &fakeAthena{}}, {Athena: &fakeAthena{}, Data: newMemObjects(), Bucket: "b"}} {
		if _, _, err := r.Rows(context.Background(), "SELECT 1", 1); err == nil {
			t.Errorf("%+v ran without its guards", r)
		}
	}
}

func TestSegmentAthenaTimeoutIsStoppedAndRecorded(t *testing.T) {
	old := segmentAthenaTimeout
	segmentAthenaTimeout = 50 * time.Millisecond
	t.Cleanup(func() { segmentAthenaTimeout = old })
	a := &fakeAthena{scanned: 300_000_000, hang: true}
	data := newMemObjects()
	r := testRunner(a, data)
	if _, _, err := r.Rows(context.Background(), "SELECT 1", 10); err == nil || !strings.Contains(err.Error(), "longer than") {
		t.Fatalf("err %v", err)
	}
	if !a.stopped["q1"] {
		t.Error("the query was not stopped")
	}
	var used segmentBudget
	_ = json.Unmarshal(data.objs["segments/web/athena/budget/2026-12-10.json"], &used)
	keys := data.keys("segments/web/athena/audit/")
	if used.Bytes != 300_000_000 || len(keys) != 1 {
		t.Fatalf("a stopped query is billed and audited: %+v, %d lines", used, len(keys))
	}
	var line segmentAudit
	_ = json.Unmarshal(data.objs[keys[0]], &line)
	if line.State != "STOPPED" {
		t.Errorf("state %q", line.State)
	}
	// The instance starts no new load for a minute.
	if _, _, err := r.Rows(context.Background(), "SELECT 1", 10); err == nil || len(a.sqls) != 1 {
		t.Fatalf("a second load right after a failure: %v, %d queries", err, len(a.sqls))
	}
	r.now = func() time.Time { return time.Date(2026, 12, 10, 12, 2, 0, 0, time.UTC) }
	a.hang = false
	if _, _, err := r.Rows(context.Background(), "SELECT 1", 10); err != nil || len(a.sqls) != 2 {
		t.Fatalf("after the pause: %v, %d queries", err, len(a.sqls))
	}
}

// Two Lambda instances (two runners on one bucket) load at once: one
// Athena query runs at a time.
func TestSegmentAthenaLeaseAcrossInstances(t *testing.T) {
	a := &fakeAthena{scanned: 1000, rows: 2, run: 80 * time.Millisecond}
	data := newMemObjects()
	var wg sync.WaitGroup
	errs := make(chan error, 6)
	for i := 0; i < 6; i++ {
		r := testRunner(a, data)
		r.now = time.Now
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, err := r.Rows(context.Background(), "SELECT 1", 10)
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Error(err)
		}
	}
	if a.maxLive != 1 || len(a.sqls) != 6 {
		t.Errorf("%d queries at once, %d in all", a.maxLive, len(a.sqls))
	}
}

func TestViewerWho(t *testing.T) {
	if v := viewerFromClaims(map[string]string{"email": "a@b.fi", "username": "u", "sub": "s"}); v.Who != "a@b.fi" {
		t.Errorf("who %q", v.Who)
	}
	if v := viewerFromClaims(map[string]string{"sub": "s"}); v.Who != "s" {
		t.Errorf("who %q", v.Who)
	}
}
