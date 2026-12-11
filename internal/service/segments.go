package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/vesahyp/clavesa/internal/observability"
	"github.com/vesahyp/clavesa/internal/segments"
)

// Segments (ADR-037): a dashboard's `segments` block names its sessions
// dataset; the server runs that deployed dataset as it is and evaluates
// segment definitions over its rows in memory. No request value reaches
// SQL.

// SegmentMaxRows caps the sessions a source may return to the segment
// builder (ADR-037 point 4).
const SegmentMaxRows = 50_000

// SegmentSnapshotRows caps the sessions a local workspace publishes in its
// snapshot (ADR-037 point 4).
const SegmentSnapshotRows = 20_000

// SegmentCacheTTL is how long the rows of a source are kept in memory.
var SegmentCacheTTL = 10 * time.Minute

// MaxSavedSegments caps the saved segments of one dashboard.
const MaxSavedSegments = 50

// SegmentSource is one dashboard with a segment source.
type SegmentSource struct {
	Slug  string `json:"slug"`
	Title string `json:"title"`
}

// SegmentRowsFunc runs a segment source dataset and returns its rows. The
// default runs it through Service.Query (the Mac); the read-only and
// hosted wirings run the deployed template or read the snapshot.
type SegmentRowsFunc func(ctx context.Context, ds DashboardDataset) (*observability.QueryResult, error)

// SegmentQueryResult is the answer of QuerySegments.
type SegmentQueryResult struct {
	*segments.Result
	// Truncated: the source returned SegmentMaxRows rows or more, so the
	// counts are of part of the data.
	Truncated bool     `json:"truncated"`
	Notes     []string `json:"notes"`
	// AsOf is when the rows were read (RFC 3339).
	AsOf string `json:"as_of,omitempty"`
}

// SavedSegment is one saved segment of a dashboard (v1, ADR-037:
// Definition) or of an event source (v2, ADR-038: V 2, Segment and
// Scope). A v1 file has no "v" and reads as it always did.
type SavedSegment struct {
	Name       string                 `json:"name"`
	V          int                    `json:"v,omitempty"`
	Definition segments.Definition    `json:"definition,omitzero"`
	Segment    *segments.EventSegment `json:"segment,omitempty"`
	Scope      string                 `json:"scope,omitempty"`
	SavedAt    string                 `json:"saved_at,omitempty"`
}

// valueCount is how many values the saved segment holds.
func (x SavedSegment) valueCount() int {
	if x.Segment != nil {
		n := 0
		for _, c := range x.Segment.Conditions {
			n += len(c.Values)
		}
		return n
	}
	return x.Definition.ValueCount()
}

// SavedSegments is the stored list of one dashboard.
type SavedSegments struct {
	Segments []SavedSegment `json:"segments"`
}

// SegmentStore keeps the saved segments of each dashboard as one JSON
// document. Get returns os.ErrNotExist (wrapped) when there is none, and
// a version of what it read; Put writes only when the stored document is
// still that version ("" = there is none yet) and returns
// ErrSegmentConflict otherwise, so two saves at once never lose one.
type SegmentStore interface {
	Get(ctx context.Context, slug string) (data []byte, version string, err error)
	Put(ctx context.Context, slug string, data []byte, version string) error
}

// ErrSegmentConflict: the saved segments changed between read and write.
var ErrSegmentConflict = errors.New("the saved segments changed at the same time; try again")

// MaxSavedBytes caps the stored document of one dashboard's saved
// segments, so it always reads back whole and fits a request.
const MaxSavedBytes = 32 << 10

// MaxExplicitSegments is how many segments a query may send itself (A and
// B); the saved ones come from the store (Request.Saved).
const MaxExplicitSegments = 2

// SegmentQueryTimeout bounds one evaluation (the hosted API stops waiting
// at 30 s; the Lambda would keep running).
var SegmentQueryTimeout = 20 * time.Second

// SegmentsDir is where the Mac keeps saved segments, in the workspace.
const SegmentsDir = ".clavesa/segments"

// fileSegmentStore is the Mac's store: .clavesa/segments/<slug>.json.
// Writes in one process are serialized by Service.segMu; the version is
// the file's contents hash.
type fileSegmentStore struct{ root string }

func (f fileSegmentStore) path(slug string) string {
	return filepath.Join(f.root, SegmentsDir, slug+".json")
}

func (f fileSegmentStore) Get(_ context.Context, slug string) ([]byte, string, error) {
	b, err := os.ReadFile(f.path(slug))
	if err != nil {
		return nil, "", err
	}
	return b, contentVersion(b), nil
}

func contentVersion(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:8])
}

func (f fileSegmentStore) Put(_ context.Context, slug string, data []byte, version string) error {
	cur, err := os.ReadFile(f.path(slug))
	switch {
	case err == nil && contentVersion(cur) != version:
		return ErrSegmentConflict
	case errors.Is(err, os.ErrNotExist) && version != "":
		return ErrSegmentConflict
	}
	if err := os.MkdirAll(filepath.Dir(f.path(slug)), 0o755); err != nil {
		return err
	}
	tmp := f.path(slug) + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, f.path(slug))
}

// WithSegmentStore sets where saved segments are kept (the hosted Lambda's
// S3 store). The default is the workspace's .clavesa/segments/.
func (s *Service) WithSegmentStore(st SegmentStore) *Service {
	s.segStore = st
	return s
}

// WithSegmentsReadOnly makes saving refuse when no store was set: the
// read-only UI on the Mac must not write into the workspace (ADR-037
// point 5). The hosted Lambda sets its S3 store, which still writes.
func (s *Service) WithSegmentsReadOnly() *Service {
	s.segReadOnly = true
	return s
}

// errSegmentsReadOnly: a save on the read-only UI with no hosted store.
type segmentsReadOnlyError struct{}

func (segmentsReadOnlyError) Error() string {
	return "saved segments are read-only here: save them in clavesa ui on the Mac or on the hosted UI"
}

// IsSegmentsReadOnly reports whether err is a refused save (405).
func IsSegmentsReadOnly(err error) bool {
	var e segmentsReadOnlyError
	return errors.As(err, &e)
}

// WithSegmentRows sets how a segment source dataset runs.
func (s *Service) WithSegmentRows(fn SegmentRowsFunc) *Service {
	s.segRows = fn
	return s
}

func (s *Service) segmentStore() SegmentStore {
	if s.segStore != nil {
		return s.segStore
	}
	return fileSegmentStore{root: s.workspace}
}

// segmentCache keeps the parsed rows of each source for SegmentCacheTTL.
// load serializes the reads on a miss, so two requests at once run the
// source once.
type segmentCache struct {
	mu      sync.Mutex
	load    sync.Mutex
	entries map[string]segmentCacheEntry
}

type segmentCacheEntry struct {
	ds        *segments.Dataset
	truncated bool
	at        time.Time
}

// SegmentSources lists the dashboards that have a segment source.
func (s *Service) SegmentSources(ctx context.Context) ([]SegmentSource, error) {
	list, err := s.ListDashboards(ctx)
	if err != nil {
		return nil, err
	}
	out := []SegmentSource{}
	for _, sum := range list {
		d, err := s.GetDashboard(ctx, sum.Slug)
		if err != nil || d.Segments == nil {
			continue
		}
		out = append(out, SegmentSource{Slug: d.Slug, Title: d.Title})
	}
	return out, nil
}

// SegmentDataset returns the segment source dataset of a dashboard.
func (s *Service) SegmentDataset(ctx context.Context, slug string) (DashboardDataset, error) {
	d, err := s.GetDashboard(ctx, slug)
	if err != nil {
		return DashboardDataset{}, err
	}
	if d.Segments == nil {
		return DashboardDataset{}, &notRegisteredError{kind: "segment source", name: slug}
	}
	for _, ds := range d.Datasets {
		if ds.Name == d.Segments.Dataset {
			return ds, nil
		}
	}
	return DashboardDataset{}, fmt.Errorf("dashboard %s: segments dataset %q not found", slug, d.Segments.Dataset)
}

// defaultSegmentRows runs the dataset through Service.Query: the Mac's
// path. A sessions dataset takes no placeholder (ADR-037): one fails here.
func (s *Service) defaultSegmentRows(ctx context.Context, ds DashboardDataset) (*observability.QueryResult, error) {
	sql, err := expandPlaceholders(ds.SQL, map[string]string{})
	if err != nil {
		return nil, err
	}
	return s.Query(ctx, sql, QueryOptions{Dir: ds.Dir, MaxRows: SegmentMaxRows})
}

// QuerySegments evaluates req over the sessions of dashboard slug. With
// req.Saved the dashboard's saved segments follow req.Segments.
func (s *Service) QuerySegments(ctx context.Context, slug string, req segments.Request) (*SegmentQueryResult, error) {
	if !validDashboardSlug(slug) {
		return nil, &segmentRequestError{fmt.Sprintf("invalid dashboard slug %q", slug)}
	}
	if len(req.Segments) > MaxExplicitSegments {
		return nil, &segmentRequestError{fmt.Sprintf("at most %d segments per request; saved ones come with \"saved\": true", MaxExplicitSegments)}
	}
	if req.Saved {
		list, err := s.ListSavedSegments(ctx, slug)
		if err != nil {
			return nil, err
		}
		for _, x := range list {
			d := x.Definition
			d.Name = x.Name
			req.Segments = append(req.Segments, d)
		}
	}
	if err := segments.ValidateRequest(req); err != nil {
		return nil, &segmentRequestError{err.Error()}
	}
	ds, err := s.SegmentDataset(ctx, slug)
	if err != nil {
		return nil, err
	}
	e, err := s.segmentRows(ctx, slug, ds)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, SegmentQueryTimeout)
	defer cancel()
	r, err := e.ds.Evaluate(ctx, req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, fmt.Errorf("the segments took longer than %s: %w", SegmentQueryTimeout, err)
		}
		return nil, &segmentRequestError{err.Error()}
	}
	out := &SegmentQueryResult{Result: r, Truncated: e.truncated, Notes: []string{}, AsOf: e.at.UTC().Format(time.RFC3339)}
	if e.truncated {
		out.Notes = append(out.Notes, fmt.Sprintf("The source has more than %d sessions; the counts are of part of the data.", SegmentMaxRows))
	}
	if e.ds.Skipped > 0 {
		out.Notes = append(out.Notes, fmt.Sprintf("%d rows had no session id, visitor id or day and are left out.", e.ds.Skipped))
	}
	if e.ds.Duplicates > 0 {
		out.Notes = append(out.Notes, fmt.Sprintf("%d rows repeated a session id; the first of each is counted.", e.ds.Duplicates))
	}
	return out, nil
}

// segmentRows returns the parsed rows of a source, from the cache when
// they are younger than SegmentCacheTTL.
func (s *Service) segmentRows(ctx context.Context, slug string, ds DashboardDataset) (segmentCacheEntry, error) {
	key := slug + "\n" + ds.Dir + "\n" + strings.TrimSpace(ds.SQL)
	c := &s.segCache
	get := func() (segmentCacheEntry, bool) {
		c.mu.Lock()
		defer c.mu.Unlock()
		e, ok := c.entries[key]
		return e, ok && time.Since(e.at) <= SegmentCacheTTL
	}
	if e, ok := get(); ok {
		return e, nil
	}
	c.load.Lock()
	defer c.load.Unlock()
	if e, ok := get(); ok {
		return e, nil
	}
	rowsFn := s.segRows
	if rowsFn == nil {
		rowsFn = s.defaultSegmentRows
	}
	res, err := rowsFn(ctx, ds)
	if err != nil {
		return segmentCacheEntry{}, fmt.Errorf("read the sessions of %s: %w", slug, err)
	}
	cols := make([]string, len(res.Columns))
	for i, col := range res.Columns {
		cols[i] = col.Name
	}
	parsed, err := segments.Load(cols, res.Rows)
	if err != nil {
		return segmentCacheEntry{}, err
	}
	e := segmentCacheEntry{ds: parsed, truncated: res.Truncated, at: time.Now()}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = map[string]segmentCacheEntry{}
	}
	for k, old := range c.entries {
		if time.Since(old.at) > SegmentCacheTTL {
			delete(c.entries, k)
		}
	}
	c.entries[key] = e
	return e, nil
}

// segmentRequestError is a bad request: a definition or range the
// segments package refuses.
type segmentRequestError struct{ msg string }

func (e *segmentRequestError) Error() string { return e.msg }

// IsSegmentRequestError reports whether err is the caller's mistake.
func IsSegmentRequestError(err error) bool {
	var e *segmentRequestError
	return errors.As(err, &e)
}

// ListSavedSegments returns the saved segments of a dashboard.
func (s *Service) ListSavedSegments(ctx context.Context, slug string) ([]SavedSegment, error) {
	if _, err := s.SegmentDataset(ctx, slug); err != nil {
		return nil, err
	}
	list, _, err := s.readSavedSegments(ctx, slug)
	return list, err
}

// readSavedSegments reads the list at a store key: a dashboard slug (v1)
// or EventSavedKey (v2). The caller checks the key.
func (s *Service) readSavedSegments(ctx context.Context, slug string) ([]SavedSegment, string, error) {
	data, version, err := s.segmentStore().Get(ctx, slug)
	if src, ok := strings.CutPrefix(slug, eventSavedPrefix); ok && errors.Is(err, os.ErrNotExist) {
		// The first v2 lists (2026-12-07) were at events-<source>, a key
		// a v1 dashboard slug could reach. Read that once; the next write
		// goes to the new key (version "": only if it is still absent).
		if data, _, err = s.segmentStore().Get(ctx, legacyEventSavedKey(src)); err == nil {
			version = ""
		}
	}
	if errors.Is(err, os.ErrNotExist) {
		return []SavedSegment{}, "", nil
	}
	if err != nil {
		return nil, "", err
	}
	var f SavedSegments
	if err := json.Unmarshal(data, &f); err != nil {
		return nil, "", fmt.Errorf("saved segments of %s: %w", slug, err)
	}
	if f.Segments == nil {
		f.Segments = []SavedSegment{}
	}
	return f.Segments, version, nil
}

// SaveSegment saves (or replaces, by name) a segment of a dashboard.
func (s *Service) SaveSegment(ctx context.Context, slug string, seg SavedSegment) ([]SavedSegment, error) {
	seg.Name = strings.TrimSpace(seg.Name)
	if seg.Name == "" || len(seg.Name) > segments.MaxNameLen {
		return nil, &segmentRequestError{fmt.Sprintf("a saved segment needs a name of 1 to %d characters", segments.MaxNameLen)}
	}
	seg.Definition.Name = ""
	if err := seg.Definition.Validate(); err != nil {
		return nil, &segmentRequestError{err.Error()}
	}
	if _, err := s.SegmentDataset(ctx, slug); err != nil {
		return nil, err
	}
	seg.SavedAt = time.Now().UTC().Format(time.RFC3339)
	return s.upsertSaved(ctx, slug, seg)
}

// upsertSaved saves seg into the list at key, replacing one of the same
// name.
func (s *Service) upsertSaved(ctx context.Context, key string, seg SavedSegment) ([]SavedSegment, error) {
	return s.updateSavedSegments(ctx, key, func(list []SavedSegment) ([]SavedSegment, error) {
		for i := range list {
			if strings.EqualFold(list[i].Name, seg.Name) {
				list[i] = seg
				return list, nil
			}
		}
		if len(list) >= MaxSavedSegments {
			return nil, &segmentRequestError{fmt.Sprintf("this list of saved segments is full (%d); delete one first", MaxSavedSegments)}
		}
		return append(list, seg), nil
	})
}

// DeleteSegment removes a saved segment of a dashboard by name.
func (s *Service) DeleteSegment(ctx context.Context, slug, name string) ([]SavedSegment, error) {
	if _, err := s.SegmentDataset(ctx, slug); err != nil {
		return nil, err
	}
	return s.deleteSaved(ctx, slug, name)
}

// deleteSaved removes a saved segment by name from the list at key.
func (s *Service) deleteSaved(ctx context.Context, key, name string) ([]SavedSegment, error) {
	return s.updateSavedSegments(ctx, key, func(list []SavedSegment) ([]SavedSegment, error) {
		out := []SavedSegment{}
		found := false
		for _, x := range list {
			if strings.EqualFold(x.Name, strings.TrimSpace(name)) {
				found = true
				continue
			}
			out = append(out, x)
		}
		if !found {
			return nil, &notRegisteredError{kind: "saved segment", name: name}
		}
		return out, nil
	})
}

// updateSavedSegments reads the list, changes it with fn and writes it
// back only if nobody wrote in between (one retry on a conflict).
func (s *Service) updateSavedSegments(ctx context.Context, slug string, fn func([]SavedSegment) ([]SavedSegment, error)) ([]SavedSegment, error) {
	if s.segStore == nil && s.segReadOnly {
		return nil, segmentsReadOnlyError{}
	}
	s.segMu.Lock()
	defer s.segMu.Unlock()
	for attempt := 0; ; attempt++ {
		list, version, err := s.readSavedSegments(ctx, slug)
		if err != nil {
			return nil, err
		}
		list, err = fn(list)
		if err != nil {
			return nil, err
		}
		data, err := json.MarshalIndent(SavedSegments{Segments: list}, "", "  ")
		if err != nil {
			return nil, err
		}
		if len(data) > MaxSavedBytes {
			return nil, &segmentRequestError{fmt.Sprintf("this list of saved segments would be larger than %d KB; delete one or save a shorter one", MaxSavedBytes>>10)}
		}
		total := 0
		for _, x := range list {
			total += x.valueCount()
		}
		if total > segments.MaxRequestValues {
			return nil, &segmentRequestError{fmt.Sprintf("this list of saved segments would hold more than %d values; delete one first", segments.MaxRequestValues)}
		}
		err = s.segmentStore().Put(ctx, slug, data, version)
		if errors.Is(err, ErrSegmentConflict) && attempt == 0 {
			continue
		}
		if err != nil {
			return nil, err
		}
		return list, nil
	}
}

// EventSavedKey is the store key of an event source's saved segments
// (ADR-038): segments/<workspace>/events/<source>.json on the hosted UI,
// .clavesa/segments/events/<source>.json on the Mac. A dashboard slug
// has no "/", so no v1 route reaches a v2 list.
func EventSavedKey(source string) string { return eventSavedPrefix + source }

const eventSavedPrefix = "events/"

// legacyEventSavedKey is where the first v2 lists were (read only).
func legacyEventSavedKey(source string) string { return "events-" + source }

// eventSourceKnown refuses a source this workspace does not have, so a
// save can only land beside a source the viewer can query.
func (s *Service) eventSourceKnown(ctx context.Context, source string) error {
	if !validDashboardSlug(source) || len(EventSavedKey(source)) > 64 {
		return &segmentRequestError{fmt.Sprintf("invalid source %q", source)}
	}
	_, ds, err := s.eventSources(ctx)
	if err != nil {
		return err
	}
	if ds[source] == nil {
		return &notRegisteredError{kind: "segment source", name: source}
	}
	return nil
}

// ListSavedEventSegments returns the saved segments of an event source.
func (s *Service) ListSavedEventSegments(ctx context.Context, source string) ([]SavedSegment, error) {
	if err := s.eventSourceKnown(ctx, source); err != nil {
		return nil, err
	}
	list, _, err := s.readSavedSegments(ctx, EventSavedKey(source))
	return list, err
}

// SaveEventSegment saves (or replaces, by name) a v2 segment of an event
// source.
func (s *Service) SaveEventSegment(ctx context.Context, source, name, scope string, seg segments.EventSegment) ([]SavedSegment, error) {
	name = strings.TrimSpace(name)
	if name == "" || len(name) > segments.MaxNameLen {
		return nil, &segmentRequestError{fmt.Sprintf("a saved segment needs a name of 1 to %d characters", segments.MaxNameLen)}
	}
	seg.Name = ""
	if seg.Match == "" {
		seg.Match = "all"
	}
	if seg.Conditions == nil {
		seg.Conditions = []segments.EventCondition{}
	}
	if err := segments.ValidateEventRequest(segments.EventRequest{Scope: scope, Segments: []segments.EventSegment{seg}}); err != nil {
		return nil, &segmentRequestError{err.Error()}
	}
	if err := s.eventSourceKnown(ctx, source); err != nil {
		return nil, err
	}
	if list, _, err := s.eventSources(ctx); err == nil {
		for _, x := range list {
			if x.Key == source && x.NoSession {
				if err := noSessionScope([]segments.EventSegment{seg}); err != nil {
					return nil, err
				}
			}
		}
	}
	return s.upsertSaved(ctx, EventSavedKey(source), SavedSegment{
		Name: name, V: 2, Segment: &seg, Scope: scope,
		SavedAt: time.Now().UTC().Format(time.RFC3339),
	})
}

// DeleteEventSegment removes a saved v2 segment by name.
func (s *Service) DeleteEventSegment(ctx context.Context, source, name string) ([]SavedSegment, error) {
	if err := s.eventSourceKnown(ctx, source); err != nil {
		return nil, err
	}
	return s.deleteSaved(ctx, EventSavedKey(source), name)
}
