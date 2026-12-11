package hosted

// The Athena runner of a cloud workspace's segment sources (ADR-038,
// update 2026-12-10). The service gives it one fixed SQL text per Ready
// table (service.BuildCloudEventExtracts); this file adds the guards of
// ADR-034 point 5:
//
//   - a daily scan budget per workspace, kept in the hosted data bucket
//     (segments/<ws>/athena/budget/<day>.json): a load is refused once the
//     day's billed bytes reach SegmentAthenaBudget, and the page says so
//   - an audit line per query (who, when, workspace, bytes, SQL hash) in
//     segments/<ws>/athena/audit/<day>/
//   - one Athena query at a time per workspace, across Lambda instances:
//     a lease object (segments/<ws>/athena/lease.json, conditional
//     writes) is held while the query runs; a load that finds it held
//     waits for it, then gets the result Athena reuses
//   - a failed load is recorded too (the bytes it scanned count), a query
//     past the time limit is stopped, and the instance starts no new load
//     for a minute after a failure
//
// The query runs in the workspace's reader workgroup, which keeps its 1 GiB
// cut-off per query, with Athena result reuse of 60 minutes.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/athena"
	athenatypes "github.com/aws/aws-sdk-go-v2/service/athena/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// SegmentAthenaBudget is how many bytes the segment loads of one workspace
// may be billed for in one UTC day: 2 GiB, about 0.01 USD at 5 USD per TB.
// A load starts only while the day is under it; one load scans at most the
// workgroup's 1 GiB cut-off, so a day ends at most 1 GiB over it.
var SegmentAthenaBudget int64 = 2 << 30

// athenaMinBilled is Athena's minimum billed scan per query: 10 MB.
const athenaMinBilled = 10_000_000

// segmentAthenaTimeout bounds one load. The HTTP API gives up at 30 s.
var segmentAthenaTimeout = 25 * time.Second

// segmentAthenaReuseMinutes is Athena's result reuse for these queries.
// The tables change with the nightly run; the Lambda's own cache keeps the
// rows 10 minutes, so most reloads in the hour are served by the reuse
// and scan nothing.
const segmentAthenaReuseMinutes = 60

// SegmentAthenaClient is the part of the Athena client the runner uses.
type SegmentAthenaClient interface {
	StartQueryExecution(ctx context.Context, in *athena.StartQueryExecutionInput, opts ...func(*athena.Options)) (*athena.StartQueryExecutionOutput, error)
	GetQueryExecution(ctx context.Context, in *athena.GetQueryExecutionInput, opts ...func(*athena.Options)) (*athena.GetQueryExecutionOutput, error)
	GetQueryResults(ctx context.Context, in *athena.GetQueryResultsInput, opts ...func(*athena.Options)) (*athena.GetQueryResultsOutput, error)
	StopQueryExecution(ctx context.Context, in *athena.StopQueryExecutionInput, opts ...func(*athena.Options)) (*athena.StopQueryExecutionOutput, error)
}

// segmentLeaseWait is how long a load waits for another instance's load
// of the same workspace.
var segmentLeaseWait = 15 * time.Second

// segmentFailPause: after a failed load, this instance starts no new one
// for this long, and answers with the same error.
var segmentFailPause = time.Minute

// errLeaseBusy: another instance's load of the workspace held the lease
// for the whole wait.
var errLeaseBusy = errors.New("segments: another load of this workspace is still running; try again in a moment")

// errAudit: the audit line could not be written.
var errAudit = errors.New("the audit line")

// ErrSegmentBudget: the workspace's segment loads used up today's budget.
var ErrSegmentBudget = errors.New("segments: this workspace's Athena budget for today is used up")

// SegmentAthena runs the segment loads of one cloud workspace.
type SegmentAthena struct {
	Athena    SegmentAthenaClient
	WorkGroup string
	// Data and Bucket: the hosted data bucket, through the Lambda's own
	// role, for the budget and the audit lines.
	Data      SegmentObjectClient
	Bucket    string
	Workspace string
	now       func() time.Time
	poll      time.Duration

	mu       sync.Mutex
	failedAt time.Time
	failErr  error
}

func (a *SegmentAthena) clock() time.Time {
	if a.now != nil {
		return a.now()
	}
	return time.Now()
}

func (a *SegmentAthena) prefix() string {
	return SegmentsPrefix + a.Workspace + "/athena/"
}

// segmentBudget is the day's use, as stored.
type segmentBudget struct {
	Bytes   int64 `json:"bytes"`
	Queries int   `json:"queries"`
}

// segmentAudit is one audit line.
type segmentAudit struct {
	At        string `json:"at"`
	Who       string `json:"who"`
	Workspace string `json:"workspace"`
	QueryID   string `json:"query_id,omitempty"`
	State     string `json:"state"`
	Scanned   int64  `json:"bytes_scanned"`
	Billed    int64  `json:"bytes_billed"`
	Reused    bool   `json:"reused,omitempty"`
	SQLHash   string `json:"sql_sha256"`
	Error     string `json:"error,omitempty"`
}

// Rows is a service.AthenaRows.
func (a *SegmentAthena) Rows(ctx context.Context, sql string, max int) ([][]string, bool, error) {
	if a == nil || a.Athena == nil || a.Data == nil || a.Bucket == "" || a.WorkGroup == "" {
		// Fail closed: no query without its budget and audit line.
		return nil, false, errors.New("segments: no Athena runner with a budget and an audit store")
	}
	a.mu.Lock()
	if a.failErr != nil && a.clock().Sub(a.failedAt) < segmentFailPause {
		err := a.failErr
		a.mu.Unlock()
		return nil, false, err
	}
	a.mu.Unlock()
	rows, truncated, err := a.load(ctx, sql, max)
	a.mu.Lock()
	// No pause for a busy lease or a used-up budget: neither is a failed
	// query, and the next load may be served at once.
	if err != nil && !errors.Is(err, errLeaseBusy) && !errors.Is(err, ErrSegmentBudget) {
		a.failedAt, a.failErr = a.clock(), err
	} else {
		a.failErr = nil
	}
	a.mu.Unlock()
	return rows, truncated, err
}

func (a *SegmentAthena) load(ctx context.Context, sql string, max int) ([][]string, bool, error) {
	// A request that goes away does not waste a started scan: the load
	// finishes for the next request, within its own time limit.
	// The wait for the lease has its own time; the query's starts after.
	lctx, lcancel := context.WithTimeout(context.WithoutCancel(ctx), segmentLeaseWait+5*time.Second)
	release, err := a.lease(lctx)
	lcancel()
	if err != nil {
		return nil, false, err
	}
	defer release()
	qctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), segmentAthenaTimeout)
	defer cancel()

	start := a.clock().UTC()
	day := start.Format("2006-01-02")
	used, _, err := a.readBudget(qctx, day)
	if err != nil {
		return nil, false, fmt.Errorf("segments: read today's Athena budget: %w", err)
	}
	if used.Bytes >= SegmentAthenaBudget {
		return nil, false, fmt.Errorf("%w (%d MiB of %d MiB); it starts again at 00:00 UTC", ErrSegmentBudget, used.Bytes>>20, SegmentAthenaBudget>>20)
	}
	who := "unknown"
	if v := viewerFrom(ctx); v != nil && v.Who != "" {
		who = v.Who
	}
	sum := sha256.Sum256([]byte(sql))
	line := segmentAudit{At: start.Format(time.RFC3339Nano), Who: who, Workspace: a.Workspace, SQLHash: hex.EncodeToString(sum[:])}

	rows, truncated, qerr := a.run(qctx, sql, max, &line)
	if qerr != nil {
		line.Error = qerr.Error()
	}
	if line.QueryID != "" {
		// Its own time: the query's may be over.
		rctx, rcancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		err := a.record(rctx, day, line)
		rcancel()
		if errors.Is(err, errAudit) {
			return nil, false, fmt.Errorf("segments: record the Athena query: %w", err)
		}
		if err != nil {
			// The audit line is written; the rows are paid for. The
			// budget missed this query's bytes: say so in the log.
			log.Printf("segments %s: the budget did not count query %s (%d bytes): %v", a.Workspace, line.QueryID, line.Billed, err)
		}
	}
	if qerr != nil {
		return nil, false, qerr
	}
	return rows, truncated, nil
}

// segmentLease is the lease object.
type segmentLease struct {
	Until int64 `json:"until_ms"`
}

// lease waits until this load holds the workspace's lease, at most
// segmentLeaseWait, and returns its release.
func (a *SegmentAthena) lease(ctx context.Context) (func(), error) {
	key := a.prefix() + "lease.json"
	// The query's time, plus stop (5 s) and record (10 s), plus a margin.
	hold := segmentAthenaTimeout + 20*time.Second
	end := a.clock().Add(segmentLeaseWait)
	for {
		now := a.clock()
		var etag string
		live := false
		out, err := a.Data.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(a.Bucket), Key: aws.String(key)})
		var nsk *s3types.NoSuchKey
		switch {
		case errors.As(err, &nsk):
		case err != nil:
			return nil, fmt.Errorf("segments: read the load lease: %w", err)
		default:
			b, _ := io.ReadAll(io.LimitReader(out.Body, 1024))
			out.Body.Close()
			etag = aws.ToString(out.ETag)
			var l segmentLease
			live = json.Unmarshal(b, &l) == nil && l.Until > now.UnixMilli()
		}
		if !live {
			b, _ := json.Marshal(segmentLease{Until: now.Add(hold).UnixMilli()})
			in := &s3.PutObjectInput{Bucket: aws.String(a.Bucket), Key: aws.String(key), Body: bytes.NewReader(b), ContentType: aws.String("application/json")}
			if etag == "" {
				in.IfNoneMatch = aws.String("*")
			} else {
				in.IfMatch = aws.String(etag)
			}
			put, err := a.Data.PutObject(ctx, in)
			if err == nil {
				mine := aws.ToString(put.ETag)
				return func() {
					// Free it at once; if another took it meanwhile, the
					// If-Match fails and its lease stays.
					b, _ := json.Marshal(segmentLease{})
					rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
					defer cancel()
					_, _ = a.Data.PutObject(rctx, &s3.PutObjectInput{Bucket: aws.String(a.Bucket), Key: aws.String(key), Body: bytes.NewReader(b), IfMatch: aws.String(mine)})
				}, nil
			}
			if !isPreconditionFailed(err) {
				return nil, fmt.Errorf("segments: take the load lease: %w", err)
			}
		}
		if a.clock().After(end) {
			return nil, errLeaseBusy
		}
		select {
		case <-ctx.Done():
			return nil, errLeaseBusy
		case <-time.After(a.pollEvery() * 2):
		}
	}
}

func isPreconditionFailed(err error) bool {
	var re interface{ HTTPStatusCode() int }
	return errors.As(err, &re) && (re.HTTPStatusCode() == 412 || re.HTTPStatusCode() == 409)
}

func (a *SegmentAthena) pollEvery() time.Duration {
	if a.poll == 0 {
		return 300 * time.Millisecond
	}
	return a.poll
}

func (a *SegmentAthena) run(ctx context.Context, sql string, max int, line *segmentAudit) ([][]string, bool, error) {
	out, err := a.Athena.StartQueryExecution(ctx, &athena.StartQueryExecutionInput{
		QueryString: aws.String(sql),
		WorkGroup:   aws.String(a.WorkGroup),
		ResultReuseConfiguration: &athenatypes.ResultReuseConfiguration{
			ResultReuseByAgeConfiguration: &athenatypes.ResultReuseByAgeConfiguration{
				Enabled: true, MaxAgeInMinutes: aws.Int32(segmentAthenaReuseMinutes),
			},
		},
	})
	if err != nil {
		line.State = "NOT_STARTED"
		return nil, false, fmt.Errorf("segments: start the Athena query: %w", err)
	}
	line.QueryID = aws.ToString(out.QueryExecutionId)
	poll := a.pollEvery()
	for {
		ex, err := a.Athena.GetQueryExecution(ctx, &athena.GetQueryExecutionInput{QueryExecutionId: out.QueryExecutionId})
		if err != nil {
			if ctx.Err() != nil {
				// The time ran out during the call.
				a.stop(out.QueryExecutionId, line)
				return nil, false, fmt.Errorf("segments: the Athena query took longer than %s", segmentAthenaTimeout)
			}
			line.State = "UNKNOWN"
			a.stop(out.QueryExecutionId, line)
			return nil, false, fmt.Errorf("segments: the Athena query: %w", err)
		}
		q := ex.QueryExecution
		if q != nil && q.Status != nil {
			switch q.Status.State {
			case athenatypes.QueryExecutionStateSucceeded, athenatypes.QueryExecutionStateFailed, athenatypes.QueryExecutionStateCancelled:
				line.State = string(q.Status.State)
				if st := q.Statistics; st != nil {
					line.Scanned = aws.ToInt64(st.DataScannedInBytes)
					if ri := st.ResultReuseInformation; ri != nil {
						line.Reused = ri.ReusedPreviousResult
					}
				}
				line.Billed = billed(line.Scanned, line.Reused)
				if q.Status.State != athenatypes.QueryExecutionStateSucceeded {
					return nil, false, fmt.Errorf("segments: the Athena query %s: %s", strings.ToLower(line.State), aws.ToString(q.Status.StateChangeReason))
				}
				return a.results(ctx, aws.ToString(out.QueryExecutionId), max)
			}
		}
		select {
		case <-ctx.Done():
			a.stop(out.QueryExecutionId, line)
			return nil, false, fmt.Errorf("segments: the Athena query took longer than %s", segmentAthenaTimeout)
		case <-time.After(poll):
		}
	}
}

// stop stops a query past its time and reads what it scanned, so the
// audit line and the budget count it.
func (a *SegmentAthena) stop(id *string, line *segmentAudit) {
	line.State = "STOPPED"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _ = a.Athena.StopQueryExecution(ctx, &athena.StopQueryExecutionInput{QueryExecutionId: id})
	if ex, err := a.Athena.GetQueryExecution(ctx, &athena.GetQueryExecutionInput{QueryExecutionId: id}); err == nil && ex.QueryExecution != nil && ex.QueryExecution.Statistics != nil {
		line.Scanned = aws.ToInt64(ex.QueryExecution.Statistics.DataScannedInBytes)
	}
	line.Billed = billed(line.Scanned, false)
}

// billed is what Athena bills for a query: nothing for a reused result or
// a query that scanned nothing, else at least 10 MB.
func billed(scanned int64, reused bool) int64 {
	if reused || scanned <= 0 {
		return 0
	}
	if scanned < athenaMinBilled {
		return athenaMinBilled
	}
	return scanned
}

// results pages the rows, header dropped, at most max.
func (a *SegmentAthena) results(ctx context.Context, id string, max int) ([][]string, bool, error) {
	var rows [][]string
	var token *string
	first := true
	for {
		page, err := a.Athena.GetQueryResults(ctx, &athena.GetQueryResultsInput{
			QueryExecutionId: aws.String(id), NextToken: token, MaxResults: aws.Int32(1000),
		})
		if err != nil {
			return nil, false, fmt.Errorf("segments: read the Athena results: %w", err)
		}
		if page.ResultSet != nil {
			for _, r := range page.ResultSet.Rows {
				if first {
					first = false // the header
					continue
				}
				if len(rows) >= max {
					return rows, true, nil
				}
				row := make([]string, len(r.Data))
				for j, d := range r.Data {
					row[j] = aws.ToString(d.VarCharValue)
				}
				rows = append(rows, row)
			}
		}
		if page.NextToken == nil {
			return rows, false, nil
		}
		token = page.NextToken
	}
}

// record writes the audit line and adds the billed bytes to the day.
func (a *SegmentAthena) record(ctx context.Context, day string, line segmentAudit) error {
	body, err := json.Marshal(line)
	if err != nil {
		return err
	}
	key := a.prefix() + "audit/" + day + "/" + strings.NewReplacer(":", "", ".", "").Replace(line.At) + "-" + line.QueryID + ".json"
	if _, err := a.Data.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(a.Bucket), Key: aws.String(key), Body: bytes.NewReader(body),
		ContentType: aws.String("application/json"), IfNoneMatch: aws.String("*"),
	}); err != nil {
		return fmt.Errorf("%w: %v", errAudit, err)
	}
	// Add to the day's use over the version read; another Lambda may
	// have written in between, so read again on a conflict.
	for attempt := 0; attempt < 5; attempt++ {
		used, etag, err := a.readBudget(ctx, day)
		if err != nil {
			return err
		}
		used.Bytes += line.Billed
		used.Queries++
		b, _ := json.Marshal(used)
		in := &s3.PutObjectInput{
			Bucket: aws.String(a.Bucket), Key: aws.String(a.prefix() + "budget/" + day + ".json"),
			Body: bytes.NewReader(b), ContentType: aws.String("application/json"),
		}
		if etag == "" {
			in.IfNoneMatch = aws.String("*")
		} else {
			in.IfMatch = aws.String(etag)
		}
		_, err = a.Data.PutObject(ctx, in)
		if isPreconditionFailed(err) {
			continue
		}
		return err
	}
	return errors.New("the budget: too many writes at once")
}

func (a *SegmentAthena) readBudget(ctx context.Context, day string) (segmentBudget, string, error) {
	out, err := a.Data.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(a.Bucket), Key: aws.String(a.prefix() + "budget/" + day + ".json"),
	})
	if err != nil {
		var nsk *s3types.NoSuchKey
		if errors.As(err, &nsk) {
			return segmentBudget{}, "", nil
		}
		return segmentBudget{}, "", err
	}
	defer out.Body.Close()
	b, err := io.ReadAll(io.LimitReader(out.Body, 4096))
	if err != nil {
		return segmentBudget{}, "", err
	}
	var used segmentBudget
	if err := json.Unmarshal(b, &used); err != nil {
		// A broken object counts as a used-up day: fail closed.
		return segmentBudget{Bytes: SegmentAthenaBudget}, aws.ToString(out.ETag), nil
	}
	return used, aws.ToString(out.ETag), nil
}
