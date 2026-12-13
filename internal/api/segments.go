package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"

	"github.com/vesahyp/clavesa/internal/httputil"
	"github.com/vesahyp/clavesa/internal/segments"
	"github.com/vesahyp/clavesa/internal/service"
)

// SegmentService is what the segments handler needs (ADR-037).
type SegmentService interface {
	SegmentSources(ctx context.Context) ([]service.SegmentSource, error)
	EventSources(ctx context.Context) ([]service.EventSource, error)
	QueryEventSegments(ctx context.Context, key string, req segments.EventRequest) (*service.EventQueryResult, error)
	QuerySegments(ctx context.Context, slug string, req segments.Request) (*service.SegmentQueryResult, error)
	ListSavedSegments(ctx context.Context, slug string) ([]service.SavedSegment, error)
	SaveSegment(ctx context.Context, slug string, seg service.SavedSegment) ([]service.SavedSegment, error)
	DeleteSegment(ctx context.Context, slug, name string) ([]service.SavedSegment, error)
	ListSavedEventSegments(ctx context.Context, source string) ([]service.SavedSegment, error)
	SaveEventSegment(ctx context.Context, source, name, scope string, seg segments.EventSegment) ([]service.SavedSegment, error)
	DeleteEventSegment(ctx context.Context, source, name string) ([]service.SavedSegment, error)
	SegmentTables(ctx context.Context) (*service.SegmentTablesResult, error)
	SaveSegmentMapping(ctx context.Context, m service.SegmentMapping, del bool) (*service.SegmentTablesResult, error)
	ListChartNotes(ctx context.Context) (*service.ChartNotesResult, error)
	AddChartNote(ctx context.Context, day, text string) (*service.ChartNotesResult, error)
	DeleteChartNote(ctx context.Context, id string) (*service.ChartNotesResult, error)
}

// ChartNoteRequest is the body of POST /segments/notes: a new note (day
// and text), or the removal of one (id and delete).
type ChartNoteRequest struct {
	Day    string `json:"day,omitempty"`
	Text   string `json:"text,omitempty"`
	ID     string `json:"id,omitempty"`
	Delete bool   `json:"delete,omitempty"`
}

// SegmentMappingRequest is the body of POST /segments/mapping (ADR-038
// point 1): the column mapping of a table, or its removal.
type SegmentMappingRequest struct {
	Table string               `json:"table"`
	Roles service.SegmentRoles `json:"roles"`
	// Users: the app's user store for the people scope (ADR-041).
	Users  *service.SegmentUsers `json:"users,omitempty"`
	Delete bool                  `json:"delete,omitempty"`
}

// SegmentsHandler serves the segment builder's routes.
type SegmentsHandler struct{ svc SegmentService }

// NewSegmentsHandler wires the handler.
func NewSegmentsHandler(svc SegmentService) *SegmentsHandler { return &SegmentsHandler{svc: svc} }

// segmentBodyMax bounds a request body (ADR-037 point 2).
const segmentBodyMax = 64 << 10

// SegmentQueryRequest is the body of POST /segments/query.
type SegmentQueryRequest struct {
	Dashboard string `json:"dashboard"`
	segments.Request
}

// EventQueryRequest is the body of POST /segments/query with "v": 2
// (ADR-038): a query over an event source.
type EventQueryRequest struct {
	V      int    `json:"v"`
	Source string `json:"source"`
	segments.EventRequest
}

// SavedSegmentRequest is the body of POST /segments/saved: a save, or a
// delete when Delete is set. With Source (ADR-038) it is a v2 segment of
// an event source, in Segment and Scope; with Dashboard a v1 one
// (ADR-037), in Definition.
type SavedSegmentRequest struct {
	Dashboard  string                 `json:"dashboard,omitempty"`
	Source     string                 `json:"source,omitempty"`
	Name       string                 `json:"name"`
	Definition segments.Definition    `json:"definition"`
	Segment    *segments.EventSegment `json:"segment,omitempty"`
	Scope      string                 `json:"scope,omitempty"`
	Delete     bool                   `json:"delete,omitempty"`
}

// RegisterRoutes mounts the routes. POST /segments/query and POST
// /segments/saved are allowed in read-only mode (ReadOnlyGuard, ADR-037).
func (h *SegmentsHandler) RegisterRoutes(mux httputil.Router) {
	mux.HandleFunc("GET /segments/sources", h.sources)
	mux.HandleFunc("POST /segments/query", h.query)
	mux.HandleFunc("GET /segments/saved", h.listSaved)
	mux.HandleFunc("POST /segments/saved", h.saveOrDelete)
	mux.HandleFunc("GET /segments/tables", h.tables)
	mux.HandleFunc("POST /segments/mapping", h.mapping)
	mux.HandleFunc("GET /segments/notes", h.notes)
	mux.HandleFunc("POST /segments/notes", h.note)
}

func (h *SegmentsHandler) notes(w http.ResponseWriter, r *http.Request) {
	out, err := h.svc.ListChartNotes(r.Context())
	if err != nil {
		writeSegmentError(w, err)
		return
	}
	httputil.WriteJSON(w, http.StatusOK, out)
}

func (h *SegmentsHandler) note(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, segmentBodyMax)
	req, ok := httputil.DecodeJSON[ChartNoteRequest](w, r)
	if !ok {
		return
	}
	var out *service.ChartNotesResult
	var err error
	if req.Delete {
		if !httputil.RequireFields(w, map[string]string{"id": req.ID}) {
			return
		}
		out, err = h.svc.DeleteChartNote(r.Context(), req.ID)
	} else {
		if !httputil.RequireFields(w, map[string]string{"day": req.Day, "text": req.Text}) {
			return
		}
		out, err = h.svc.AddChartNote(r.Context(), req.Day, req.Text)
	}
	if err != nil {
		writeSegmentError(w, err)
		return
	}
	httputil.WriteJSON(w, http.StatusOK, out)
}

func (h *SegmentsHandler) tables(w http.ResponseWriter, r *http.Request) {
	out, err := h.svc.SegmentTables(r.Context())
	if err != nil {
		writeSegmentError(w, err)
		return
	}
	httputil.WriteJSON(w, http.StatusOK, out)
}

func (h *SegmentsHandler) mapping(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, segmentBodyMax)
	req, ok := httputil.DecodeJSON[SegmentMappingRequest](w, r)
	if !ok {
		return
	}
	if !httputil.RequireFields(w, map[string]string{"table": req.Table}) {
		return
	}
	out, err := h.svc.SaveSegmentMapping(r.Context(), service.SegmentMapping{Table: req.Table, Roles: req.Roles, Users: req.Users}, req.Delete)
	if err != nil {
		writeSegmentError(w, err)
		return
	}
	httputil.WriteJSON(w, http.StatusOK, out)
}

func (h *SegmentsHandler) sources(w http.ResponseWriter, r *http.Request) {
	out, err := h.svc.SegmentSources(r.Context())
	if err != nil {
		httputil.WriteError(w, http.StatusInternalServerError, "list segment sources: "+err.Error())
		return
	}
	// Event sources (ADR-038) beside the dashboard ones. One that cannot
	// be read leaves the list as it is: the page then offers none.
	ev, err := h.svc.EventSources(r.Context())
	if err != nil {
		ev = []service.EventSource{}
	}
	httputil.WriteJSON(w, http.StatusOK, map[string]any{"sources": out, "events": ev})
}

func (h *SegmentsHandler) query(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, segmentBodyMax)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		httputil.WriteError(w, http.StatusRequestEntityTooLarge, "the body is larger than 64 KB")
		return
	}
	var probe struct {
		V int `json:"v"`
	}
	_ = json.Unmarshal(raw, &probe)
	if probe.V == 2 {
		var req EventQueryRequest
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&req); err != nil {
			httputil.WriteError(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
			return
		}
		if !httputil.RequireFields(w, map[string]string{"source": req.Source}) {
			return
		}
		res, err := h.svc.QueryEventSegments(r.Context(), req.Source, req.EventRequest)
		if err != nil {
			writeSegmentError(w, err)
			return
		}
		httputil.WriteJSON(w, http.StatusOK, res)
		return
	}
	r.Body = io.NopCloser(bytes.NewReader(raw))
	req, ok := httputil.DecodeJSON[SegmentQueryRequest](w, r)
	if !ok {
		return
	}
	if !httputil.RequireFields(w, map[string]string{"dashboard": req.Dashboard}) {
		return
	}
	res, err := h.svc.QuerySegments(r.Context(), req.Dashboard, req.Request)
	if err != nil {
		writeSegmentError(w, err)
		return
	}
	httputil.WriteJSON(w, http.StatusOK, res)
}

func (h *SegmentsHandler) listSaved(w http.ResponseWriter, r *http.Request) {
	if src := r.URL.Query().Get("source"); src != "" {
		out, err := h.svc.ListSavedEventSegments(r.Context(), src)
		if err != nil {
			writeSegmentError(w, err)
			return
		}
		httputil.WriteJSON(w, http.StatusOK, map[string]any{"segments": out})
		return
	}
	slug := r.URL.Query().Get("dashboard")
	if !httputil.RequireFields(w, map[string]string{"dashboard": slug}) {
		return
	}
	out, err := h.svc.ListSavedSegments(r.Context(), slug)
	if err != nil {
		writeSegmentError(w, err)
		return
	}
	httputil.WriteJSON(w, http.StatusOK, map[string]any{"segments": out})
}

func (h *SegmentsHandler) saveOrDelete(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, segmentBodyMax)
	req, ok := httputil.DecodeJSON[SavedSegmentRequest](w, r)
	if !ok {
		return
	}
	var out []service.SavedSegment
	var err error
	if req.Source != "" {
		if !httputil.RequireFields(w, map[string]string{"name": req.Name}) {
			return
		}
		switch {
		case req.Delete:
			out, err = h.svc.DeleteEventSegment(r.Context(), req.Source, req.Name)
		case req.Segment == nil:
			httputil.WriteError(w, http.StatusBadRequest, "segment is required")
			return
		default:
			out, err = h.svc.SaveEventSegment(r.Context(), req.Source, req.Name, req.Scope, *req.Segment)
		}
		if err != nil {
			writeSegmentError(w, err)
			return
		}
		httputil.WriteJSON(w, http.StatusOK, map[string]any{"segments": out})
		return
	}
	if !httputil.RequireFields(w, map[string]string{"dashboard": req.Dashboard, "name": req.Name}) {
		return
	}
	if req.Delete {
		out, err = h.svc.DeleteSegment(r.Context(), req.Dashboard, req.Name)
	} else {
		out, err = h.svc.SaveSegment(r.Context(), req.Dashboard, service.SavedSegment{Name: req.Name, Definition: req.Definition})
	}
	if err != nil {
		writeSegmentError(w, err)
		return
	}
	httputil.WriteJSON(w, http.StatusOK, map[string]any{"segments": out})
}

func writeSegmentError(w http.ResponseWriter, err error) {
	switch {
	case service.IsMappingForbidden(err):
		httputil.WriteError(w, http.StatusForbidden, err.Error())
	case service.IsSegmentsReadOnly(err):
		httputil.WriteError(w, http.StatusMethodNotAllowed, err.Error())
	case errors.Is(err, service.ErrSegmentConflict):
		httputil.WriteError(w, http.StatusConflict, err.Error())
	case service.IsSegmentRequestError(err):
		httputil.WriteError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, os.ErrNotExist):
		httputil.WriteError(w, http.StatusNotFound, err.Error())
	default:
		httputil.WriteError(w, http.StatusInternalServerError, err.Error())
	}
}
