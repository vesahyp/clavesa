package service

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"github.com/vesahyp/clavesa/internal/observability"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sts"

	"github.com/vesahyp/clavesa/internal/workspace"
)

// HostedSummaryKey is the data-bucket key of a workspace's stored summary
// (ADR-032 section 2): summaries/<name>.json.
func HostedSummaryKey(name string) string { return "summaries/" + name + ".json" }

// PublishResult reports one `workspace summary --publish`.
type PublishResult struct {
	URI         string `json:"uri"`
	GeneratedAt string `json:"generated_at"`
	// Incomplete names what should be in the publish and is not, because a
	// read failed or time ran out. What the 2 MB cap leaves out is not here.
	Incomplete []string `json:"incomplete,omitempty"`
}

// Err is nil for a complete publish, else an error that says what is missing.
func (r *PublishResult) Err() error {
	if r == nil {
		return nil
	}
	return IncompletePublish(r.Incomplete)
}

// IncompletePublish is the error for a publish without the parts in missing,
// nil when there are none.
func IncompletePublish(missing []string) error {
	switch len(missing) {
	case 0:
		return nil
	case 1:
		return fmt.Errorf("the published summary is incomplete: %s", missing[0])
	}
	return fmt.Errorf("the published summary is incomplete, %d parts are missing:\n  %s", len(missing), strings.Join(missing, "\n  "))
}

// SummaryPutter writes the summary object. Tests swap newSummaryPutter.
type SummaryPutter interface {
	PutSummary(ctx context.Context, bucket, key string, body []byte) error
}

// newSummaryPutter assumes the hosted UI's publisher role with the
// workspace's own AWS identity (the Mac's profile; no new key) and
// returns an S3 writer in the data bucket's region.
var newSummaryPutter = func(ctx context.Context, root, sessionName string, wk HostedWellKnown) (SummaryPutter, error) {
	cfg, err := workspace.LoadAWSConfig(ctx, root)
	if err != nil {
		return nil, fmt.Errorf("load AWS config: %w", err)
	}
	prov := stscreds.NewAssumeRoleProvider(sts.NewFromConfig(cfg), wk.PublisherRoleARN, func(o *stscreds.AssumeRoleOptions) {
		o.RoleSessionName = sessionName
		o.Duration = 15 * time.Minute
	})
	pub := cfg.Copy()
	pub.Credentials = aws.NewCredentialsCache(prov)
	if wk.Region != "" {
		pub.Region = wk.Region
	}
	return s3SummaryPutter{c: s3.NewFromConfig(pub)}, nil
}

type s3SummaryPutter struct{ c *s3.Client }

func (p s3SummaryPutter) PutSummary(ctx context.Context, bucket, key string, body []byte) error {
	_, err := p.c.PutObject(ctx, &s3.PutObjectInput{
		Bucket:       aws.String(bucket),
		Key:          aws.String(key),
		Body:         bytes.NewReader(body),
		ContentType:  aws.String("application/json"),
		CacheControl: aws.String("no-cache"),
	})
	return err
}

// PublishSummary writes sum to the hosted UI's data bucket at
// summaries/<workspace name>.json through the publisher role (ADR-032
// section 2, "Local-warehouse workspaces: pushed from the Mac"). The
// bucket, region and role come from the hosted UI's well-known document,
// read from the workspace's hosted block URL. The publisher role may
// write only the names registered as local-warehouse workspaces in
// hosted/infra/workspaces.tf; any other name is refused by S3.
func (s *Service) PublishSummary(ctx context.Context, sum *WorkspaceSummary) (*PublishResult, error) {
	m, err := s.loadManifest()
	if err != nil {
		return nil, err
	}
	if m.Hosted == nil {
		return nil, fmt.Errorf("the workspace is not hosted: run clavesa workspace hosted enable --url <url> first")
	}
	// A local workspace's block records the publisher role and the data
	// bucket at enable time; any other block reads them from the
	// well-known document.
	var wk HostedWellKnown
	if m.Hosted.IsLocal() {
		wk = HostedWellKnown{PublisherRoleARN: m.Hosted.PublisherRoleARN, DataBucket: m.Hosted.DataBucket, Region: m.Hosted.Region}
	} else if wk, err = hostedWellKnown(ctx, m.Hosted.URL); err != nil {
		return nil, err
	}
	if wk.PublisherRoleARN == "" || wk.DataBucket == "" {
		return nil, fmt.Errorf("%s%s names no publisher role or data bucket", m.Hosted.URL, HostedWellKnownPath)
	}
	name, body, missing, err := s.publishBody(ctx, sum, m.Name)
	if err != nil {
		return nil, err
	}
	// The upload has its own time, so a slow summary or snapshot never
	// loses the whole publish (slice 5 review, finding 3).
	putCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), PutTimeout)
	defer cancel()
	put, err := newSummaryPutter(putCtx, s.workspace, "clavesa-publish-"+sessionSafe(name), wk)
	if err != nil {
		return nil, fmt.Errorf("publish summary: %w", err)
	}
	key := HostedSummaryKey(name)
	if err := put.PutSummary(putCtx, wk.DataBucket, key, body); err != nil {
		return nil, fmt.Errorf("publish summary to s3://%s/%s: %w", wk.DataBucket, key, err)
	}
	return &PublishResult{URI: "s3://" + wk.DataBucket + "/" + key, GeneratedAt: sum.GeneratedAt, Incomplete: missing}, nil
}

// sessionSafe keeps the characters an STS role session name allows, cut
// to fit the 64-character limit with its prefix.
func sessionSafe(s string) string {
	out := make([]byte, 0, len(s))
	for i := 0; i < len(s) && len(out) < 40; i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == '@' || c == '=' || c == ',' {
			out = append(out, c)
		}
	}
	return string(out)
}

// RunEndPublishTimeout bounds the summary and the upload at the end of a
// run, so a slow network never holds up a nightly job for long.
const RunEndPublishTimeout = 30 * time.Second

// PublishAfterRun computes the workspace summary and publishes it when
// the workspace is a local-warehouse workspace with a hosted block
// (ADR-032 section 2, "pushed from the Mac"). It returns (nil, nil) when
// there is nothing to publish. `clavesa pipeline run` calls it after a
// local run, failed or not, and exits non-zero when it fails or is
// incomplete.
func (s *Service) PublishAfterRun(ctx context.Context) (*PublishResult, error) {
	m, err := s.loadManifest()
	if err != nil || m == nil || !m.Hosted.IsLocal() {
		return nil, nil
	}
	if workspace.LoadWarehouse(s.workspace) != workspace.WarehouseLocal {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, RunEndPublishTimeout)
	defer cancel()
	sum, err := s.WorkspaceSummary(ctx, WorkspaceSummaryQuery{})
	if err != nil {
		return nil, err
	}
	return s.PublishSummary(ctx, sum)
}

// PublishMaxBytes caps a published summary (ADR-036). The runs part is
// about 100 to 160 KB; the snapshot fills the rest.
const PublishMaxBytes = 2 << 20

// marshalWithinCap marshals sum, and when it is over max drops, until it
// fits and with notes: the notebooks, the dashboard results for the other
// select values, the filters' option lists, the sample rows, the oldest quarter of the largest event
// extract (ADR-038; marked truncated), then the snapshot's widget results,
// then its table snapshots. The runs part is never dropped. When nothing is left to drop it returns
// the oversize body, as before.
func marshalWithinCap(sum *WorkspaceSummary, max int) ([]byte, error) {
	body, err := json.Marshal(sum)
	if err != nil || len(body) <= max || sum.Drill == nil {
		return body, err
	}
	cp := *sum
	d := *sum.Drill
	// The notebooks go first (ADR-046): the largest one at a time, with
	// a note, before anything the snapshot holds.
	tree := make(map[string]string, len(d.Tree))
	for k, v := range d.Tree {
		tree[k] = v
	}
	d.Tree, cp.Drill = tree, &d
	d.Notes = append([]string(nil), d.Notes...)
	for len(body) > max {
		big := ""
		for k, v := range tree {
			if strings.HasPrefix(k, "notebooks/") && (big == "" || len(v) > len(tree[big])) {
				big = k
			}
		}
		if big == "" {
			break
		}
		delete(tree, big)
		d.Notes = append(d.Notes, "notebook "+strings.TrimPrefix(big, "notebooks/")+" was left out: the published summary is capped at 2 MB")
		if body, err = json.Marshal(&cp); err != nil {
			return nil, err
		}
	}
	if len(body) <= max || sum.Drill.Snapshot == nil {
		return body, nil
	}
	snap := *sum.Drill.Snapshot
	d.Snapshot, cp.Drill = &snap, &d
	widgets := make(map[string]*observability.QueryResult, len(snap.Widgets))
	for k, v := range snap.Widgets {
		widgets[k] = v
	}
	snaps := make(map[string]*observability.SnapshotsResult, len(snap.Snapshots))
	for k, v := range snap.Snapshots {
		snaps[k] = v
	}
	samples := make(map[string]*observability.SampleTableResult, len(snap.Samples))
	for k, v := range snap.Samples {
		samples[k] = v
	}
	picks := maps.Clone(snap.Picks)
	picksNoted := false
	pickSize := make(map[string]int, len(picks))
	for k, v := range picks {
		b, _ := json.Marshal(v)
		pickSize[k] = len(b)
	}
	pickOrder := slices.SortedFunc(maps.Keys(picks), func(a, b string) int {
		return cmp.Or(pickSize[b]-pickSize[a], strings.Compare(a, b))
	})
	snap.Widgets, snap.Snapshots, snap.Samples, snap.Picks = widgets, snaps, samples, picks
	events := append([]EventExtract(nil), snap.Events...)
	snap.Events = events
	eventsNoted := false
	for len(body) > max {
		big := -1
		for i := range events {
			if len(events[i].Rows) > 0 && (big < 0 || len(events[i].Rows) > len(events[big].Rows)) {
				big = i
			}
		}
		switch {
		case len(pickOrder) > 0:
			// They go before anything else of the snapshot, the largest first;
			// every widget keeps its default's result.
			delete(picks, pickOrder[0])
			pickOrder = pickOrder[1:]
			if !picksNoted {
				snap.Notes = append(snap.Notes, "dashboard results for some picked values were left out: the published summary is capped at 2 MB")
				picksNoted = true
			}
		case len(snap.Options) > 0:
			snap.Options = nil
			snap.Notes = append(snap.Notes, "the option lists of the dashboard filters were left out: the published summary is capped at 2 MB")
		case len(samples) > 0:
			// The sample rows are the least needed part (ADR-046): all go
			// at once, with one note.
			for k := range samples {
				delete(samples, k)
			}
			snap.Notes = append(snap.Notes, "the sample rows of the output tables were left out: the published summary is capped at 2 MB")
		case big >= 0:
			// Rows are newest first: keep the newest three quarters.
			x := &events[big]
			x.Rows = x.Rows[:len(x.Rows)*3/4]
			x.Truncated = true
			if !eventsNoted {
				snap.Notes = append(snap.Notes, "the oldest segment events were left out: the published summary is capped at 2 MB")
				eventsNoted = true
			}
		case len(widgets) > 0:
			for k := range widgets {
				delete(widgets, k)
				break
			}
			snap.Notes = append(snap.Notes, "a dashboard widget result was left out: the published summary is capped at 2 MB")
		case len(snaps) > 0:
			for k := range snaps {
				delete(snaps, k)
				break
			}
			snap.Notes = append(snap.Notes, "a table's snapshots were left out: the published summary is capped at 2 MB")
		default:
			return body, nil
		}
		if body, err = json.Marshal(&cp); err != nil {
			return nil, err
		}
	}
	return body, nil
}

// PutTimeout bounds the role assume and the upload of a publish, apart
// from the time the summary and its snapshot took.
const PutTimeout = 15 * time.Second

// PublishBody is the exact object --publish uploads (summary, drill and
// snapshot, within the cap, no path on the Mac), for a test bench such as
// make hosted-local to serve without S3, and what is missing from it
// (PublishResult.Incomplete). Nothing is uploaded.
func (s *Service) PublishBody(ctx context.Context, sum *WorkspaceSummary) ([]byte, []string, error) {
	m, err := s.loadManifest()
	if err != nil {
		return nil, nil, err
	}
	_, body, missing, err := s.publishBody(ctx, sum, m.Name)
	return body, missing, err
}

// publishBody marshals what a publish uploads, the name it is stored under
// and what is missing from it.
func (s *Service) publishBody(ctx context.Context, sum *WorkspaceSummary, fallbackName string) (name string, body []byte, missing []string, err error) {
	name = sum.Name
	if name == "" {
		name = fallbackName
	}
	// A local-warehouse workspace has no live read path from the hosted
	// UI: its published summary carries the drill-down the Pipeline and
	// Run pages draw from (ADR-032 section 2).
	if sum.Kind == "local" && sum.Drill == nil {
		withDrill := *sum
		withDrill.Drill = s.SummaryDrill(ctx, sum)
		sum = &withDrill
	}
	if sum.Drill != nil && sum.Drill.Snapshot != nil {
		missing = sum.Drill.Snapshot.incomplete
	}
	if body, err = marshalWithinCap(sum, PublishMaxBytes); err != nil {
		return "", nil, nil, err
	}
	// No path on the Mac leaves it (ADR-032; slice 5 review, finding 4):
	// a snapshot whose bytes still name the workspace root is dropped.
	if abs, _ := filepath.Abs(s.workspace); abs != "" && sum.Drill != nil && sum.Drill.Snapshot != nil && bytes.Contains(body, []byte(abs)) {
		cp, d := *sum, *sum.Drill
		d.Snapshot, cp.Drill = nil, &d
		if body, err = marshalWithinCap(&cp, PublishMaxBytes); err != nil {
			return "", nil, nil, err
		}
		missing = append([]string{"the whole snapshot, it named a path on this machine"}, missing...)
	}
	return name, body, missing, nil
}
