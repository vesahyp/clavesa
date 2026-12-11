package service

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

// Notes on the Segments chart: a day and a short text an admin writes
// ("newsletter sent", "price list out"), drawn as a marked line on that
// day. One document per workspace beside the saved segments, with the
// same store, isolation and conditional writes.

// NotesKey is the store key of the chart notes:
// segments/<workspace>/notes/chart.json on the hosted UI,
// .clavesa/segments/notes/chart.json on the Mac. A dashboard slug has no
// "/", so no saved-segment route reaches it.
const NotesKey = "notes/chart"

// Limits on the chart notes of a workspace.
const (
	MaxChartNotes   = 100
	MaxChartNoteLen = 200
)

// ChartNote is one note.
type ChartNote struct {
	ID      string `json:"id"`
	Day     string `json:"day"`
	Text    string `json:"text"`
	SavedAt string `json:"saved_at,omitempty"`
}

// ChartNotes is the stored document.
type ChartNotes struct {
	Notes []ChartNote `json:"notes"`
}

// ChartNotesResult is the answer of GET and POST /segments/notes.
type ChartNotesResult struct {
	Notes []ChartNote `json:"notes"`
	// CanEdit: this person may add and delete notes (an admin, or the Mac).
	CanEdit bool `json:"can_edit"`
}

func (s *Service) readNotes(ctx context.Context) ([]ChartNote, string, error) {
	data, version, err := s.segmentStore().Get(ctx, NotesKey)
	if errors.Is(err, os.ErrNotExist) {
		return []ChartNote{}, "", nil
	}
	if err != nil {
		return nil, "", err
	}
	var doc ChartNotes
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, "", fmt.Errorf("the chart notes: %w", err)
	}
	if doc.Notes == nil {
		doc.Notes = []ChartNote{}
	}
	return doc.Notes, version, nil
}

// ListChartNotes returns the notes, oldest day first.
func (s *Service) ListChartNotes(ctx context.Context) (*ChartNotesResult, error) {
	list, _, err := s.readNotes(ctx)
	if err != nil {
		return nil, err
	}
	return &ChartNotesResult{Notes: list, CanEdit: canMap(ctx) && !(s.segStore == nil && s.segReadOnly)}, nil
}

// AddChartNote adds a note on day. Admins only on the hosted UI.
func (s *Service) AddChartNote(ctx context.Context, day, text string) (*ChartNotesResult, error) {
	day, text = strings.TrimSpace(day), strings.TrimSpace(text)
	if _, err := time.Parse("2006-01-02", day); err != nil {
		return nil, &segmentRequestError{fmt.Sprintf("day %q is not a yyyy-mm-dd day", day)}
	}
	if text == "" || utf8.RuneCountInString(text) > MaxChartNoteLen {
		return nil, &segmentRequestError{fmt.Sprintf("a note is 1 to %d characters", MaxChartNoteLen)}
	}
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		return nil, err
	}
	n := ChartNote{ID: hex.EncodeToString(b[:]), Day: day, Text: text, SavedAt: time.Now().UTC().Format(time.RFC3339)}
	return s.updateNotes(ctx, func(list []ChartNote) ([]ChartNote, error) {
		if len(list) >= MaxChartNotes {
			return nil, &segmentRequestError{fmt.Sprintf("at most %d notes; delete one first", MaxChartNotes)}
		}
		return append(list, n), nil
	})
}

// DeleteChartNote removes a note by id. Admins only on the hosted UI.
func (s *Service) DeleteChartNote(ctx context.Context, id string) (*ChartNotesResult, error) {
	return s.updateNotes(ctx, func(list []ChartNote) ([]ChartNote, error) {
		out := []ChartNote{}
		for _, n := range list {
			if n.ID != id {
				out = append(out, n)
			}
		}
		if len(out) == len(list) {
			return nil, &notRegisteredError{kind: "note", name: id}
		}
		return out, nil
	})
}

func (s *Service) updateNotes(ctx context.Context, fn func([]ChartNote) ([]ChartNote, error)) (*ChartNotesResult, error) {
	if !canMap(ctx) {
		return nil, mappingForbiddenError{what: "write notes on the chart"}
	}
	if s.segStore == nil && s.segReadOnly {
		return nil, segmentsReadOnlyError{}
	}
	s.segMu.Lock()
	defer s.segMu.Unlock()
	for attempt := 0; ; attempt++ {
		list, version, err := s.readNotes(ctx)
		if err != nil {
			return nil, err
		}
		if list, err = fn(list); err != nil {
			return nil, err
		}
		sort.SliceStable(list, func(i, j int) bool { return list[i].Day < list[j].Day })
		data, err := json.MarshalIndent(ChartNotes{Notes: list}, "", "  ")
		if err != nil {
			return nil, err
		}
		if len(data) > MaxSavedBytes {
			return nil, &segmentRequestError{fmt.Sprintf("the notes would be larger than %d KB; delete one first", MaxSavedBytes>>10)}
		}
		err = s.segmentStore().Put(ctx, NotesKey, data, version)
		if errors.Is(err, ErrSegmentConflict) && attempt == 0 {
			continue
		}
		if err != nil {
			return nil, err
		}
		return &ChartNotesResult{Notes: list, CanEdit: true}, nil
	}
}
