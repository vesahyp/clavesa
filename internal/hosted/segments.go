package hosted

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/vesahyp/clavesa/internal/observability"
	"github.com/vesahyp/clavesa/internal/service"
)

// SegmentsPrefix is where the hosted UI keeps saved segments in the data
// bucket (ADR-037 point 5): segments/<workspace>/<dashboard>.json. The
// Lambda's role may write this prefix (hosted/infra/api.tf).
const SegmentsPrefix = "segments/"

// SegmentObjectClient is the part of the S3 client the store uses.
type SegmentObjectClient interface {
	GetObject(ctx context.Context, in *s3.GetObjectInput, opts ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	PutObject(ctx context.Context, in *s3.PutObjectInput, opts ...func(*s3.Options)) (*s3.PutObjectOutput, error)
}

// S3SegmentStore is the service.SegmentStore of one workspace in the data
// bucket, read and written with the Lambda's own role.
type S3SegmentStore struct {
	Client    SegmentObjectClient
	Bucket    string
	Workspace string
}

// SegmentKey is the object key of a dashboard's saved segments.
func SegmentKey(ws, slug string) string { return service.HostedSegmentObject(ws, slug) }

func (s S3SegmentStore) Get(ctx context.Context, slug string) ([]byte, string, error) {
	out, err := s.Client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(s.Bucket), Key: aws.String(SegmentKey(s.Workspace, slug)),
	})
	if err != nil {
		var nsk *s3types.NoSuchKey
		if errors.As(err, &nsk) {
			return nil, "", fmt.Errorf("saved segments of %s: %w", slug, os.ErrNotExist)
		}
		return nil, "", err
	}
	defer out.Body.Close()
	b, err := io.ReadAll(io.LimitReader(out.Body, service.MaxSavedBytes+1))
	if err != nil {
		return nil, "", err
	}
	if len(b) > service.MaxSavedBytes {
		return nil, "", fmt.Errorf("saved segments of %s: the stored object is larger than %d bytes", slug, service.MaxSavedBytes)
	}
	return b, aws.ToString(out.ETag), nil
}

// Put writes only over the version read (If-Match), or only when there is
// no object yet (If-None-Match); S3 answers 412 otherwise.
func (s S3SegmentStore) Put(ctx context.Context, slug string, data []byte, version string) error {
	in := &s3.PutObjectInput{
		Bucket:      aws.String(s.Bucket),
		Key:         aws.String(SegmentKey(s.Workspace, slug)),
		Body:        bytes.NewReader(data),
		ContentType: aws.String("application/json"),
	}
	if version == "" {
		in.IfNoneMatch = aws.String("*")
	} else {
		in.IfMatch = aws.String(version)
	}
	_, err := s.Client.PutObject(ctx, in)
	var re interface{ HTTPStatusCode() int }
	if errors.As(err, &re) && (re.HTTPStatusCode() == 412 || re.HTTPStatusCode() == 409) {
		return service.ErrSegmentConflict
	}
	return err
}

// snapshotSegmentRows reads a local workspace's segment source rows from
// its published snapshot (ADR-037 point 4): the dataset's stored result,
// keyed as a widget result. Nothing runs.
func snapshotSegmentRows(snap *service.DrillSnapshot) service.SegmentRowsFunc {
	return func(_ context.Context, ds service.DashboardDataset) (*observability.QueryResult, error) {
		if snap != nil {
			if res, ok := snap.Segments[service.DashboardWidgetKey(ds.Dir, ds.SQL)]; ok && res != nil {
				return res, nil
			}
		}
		return nil, errors.New("the Mac has not published this segment source; it publishes it with the snapshot after the next run (ADR-037)")
	}
}

// ServedSummary is a stored summary as GET /api/workspaces and GET
// /api/workspace/summary send it: without the drill. The cards and the
// overview read the top-level health; the drill pages are answered on
// the server from the opened workspace (local.go), so the browser never
// needs the drill's step code, notebooks and sample rows, up to 2 MB per
// workspace (review of v2.35.0, finding 3). That also keeps out the
// drill's segment rows (ADR-037) and event extracts (ADR-038): a viewer
// gets segment counts through /segments/query only. A body that does not
// parse is returned as it is.
func ServedSummary(body []byte) []byte {
	if !bytes.Contains(body, []byte(`"drill"`)) {
		return body
	}
	var top map[string]json.RawMessage
	if json.Unmarshal(body, &top) != nil {
		return body
	}
	if _, ok := top["drill"]; !ok {
		return body
	}
	delete(top, "drill")
	out, err := json.Marshal(top)
	if err != nil {
		return body
	}
	return out
}

// noEventExtracts is the event source of a cloud workspace opened with no
// data store for the budget and the audit lines: none.
func noEventExtracts(context.Context) ([]service.EventExtract, error) { return nil, nil }

// snapshotEventExtracts reads a local workspace's event extracts from its
// published snapshot (ADR-038). Nothing runs.
func snapshotEventExtracts(snap *service.DrillSnapshot) service.EventExtractsFunc {
	return func(context.Context) ([]service.EventExtract, error) {
		if snap == nil {
			return nil, nil
		}
		return snap.Events, nil
	}
}

// snapshotCatalog is the data choice's catalog of a local workspace: the
// published snapshot's listing (ADR-038 point 1). Nothing runs.
func snapshotCatalog(snap *service.DrillSnapshot) service.SegmentCatalogFunc {
	return func(context.Context) (json.RawMessage, error) {
		if snap == nil || len(snap.Catalog) == 0 {
			return nil, errors.New("the Mac has not published its tables yet; it does with the next run")
		}
		return snap.Catalog, nil
	}
}
