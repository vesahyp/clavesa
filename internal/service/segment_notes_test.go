package service

import (
	"context"
	"strings"
	"testing"
)

func TestChartNotes(t *testing.T) {
	s := mappingService(t)
	ctx := context.Background()
	if _, err := s.AddChartNote(WithCanMap(ctx, false), "2026-12-05", "x"); !IsMappingForbidden(err) {
		t.Fatalf("a viewer wrote a note: %v", err)
	}
	if r, _ := s.ListChartNotes(WithCanMap(ctx, false)); r.CanEdit || len(r.Notes) != 0 {
		t.Fatalf("viewer list = %+v", r)
	}
	if _, err := s.AddChartNote(ctx, "2026-12-05", "Newsletter sent"); err != nil {
		t.Fatal(err)
	}
	r, err := s.AddChartNote(ctx, "2026-12-01", "Price list out")
	if err != nil || len(r.Notes) != 2 || r.Notes[0].Day != "2026-12-01" || r.Notes[0].ID == "" {
		t.Fatalf("add = %+v %v", r, err)
	}
	for name, c := range map[string][2]string{"bad day": {"5.12.2026", "x"}, "empty": {"2026-12-01", " "}, "long": {"2026-12-01", strings.Repeat("ä", MaxChartNoteLen+1)}} {
		if _, err := s.AddChartNote(ctx, c[0], c[1]); !IsSegmentRequestError(err) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := s.ListSavedSegments(ctx, NotesKey); err == nil {
		t.Error("v1 list reached the notes")
	}
	if _, err := s.DeleteChartNote(WithCanMap(ctx, false), r.Notes[0].ID); !IsMappingForbidden(err) {
		t.Fatalf("a viewer deleted a note: %v", err)
	}
	if r, err = s.DeleteChartNote(ctx, r.Notes[0].ID); err != nil || len(r.Notes) != 1 || r.Notes[0].Text != "Newsletter sent" {
		t.Fatalf("delete = %+v %v", r, err)
	}
	for i := 1; i < MaxChartNotes; i++ {
		if _, err := s.AddChartNote(ctx, "2026-12-02", "n"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.AddChartNote(ctx, "2026-12-02", "one more"); !IsSegmentRequestError(err) {
		t.Fatalf("over the cap: %v", err)
	}
}
