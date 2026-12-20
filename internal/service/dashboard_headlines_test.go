package service

import (
	"context"
	"strings"
	"testing"
)

func TestDashboardHeadlines(t *testing.T) {
	s := dashService(t, &fakeProvider{})
	ctx := context.Background()
	ds := []DashboardDataset{{Name: "d1", Dir: "demo", SQL: "SELECT 1"}}
	ctl := []DashboardControl{{Name: "tr", Type: "time_range", Default: "now-7d"}}
	// "b" sorts after "a"; widgets declared out of layout order.
	b := Dashboard{Slug: "b", Title: "B", Datasets: ds, Controls: ctl, Widgets: []DashboardWidget{
		{ID: "late", Type: "table", Dataset: "d1", Headline: true, Layout: DashboardWidgetLayout{X: 0, Y: 4, W: 6, H: 2}},
		{ID: "right", Type: "table", Dataset: "d1", Headline: true, Layout: DashboardWidgetLayout{X: 6, Y: 0, W: 6, H: 2}},
		{ID: "left", Type: "table", Dataset: "d1", Headline: true, Layout: DashboardWidgetLayout{X: 0, Y: 0, W: 6, H: 2}},
		{ID: "plain", Type: "table", Dataset: "d1", Layout: DashboardWidgetLayout{X: 0, Y: 2, W: 6, H: 2}},
	}}
	a := Dashboard{Slug: "a", Title: "A", Datasets: ds, Widgets: []DashboardWidget{
		{ID: "one", Type: "big_number", Dataset: "d1", Headline: true, Layout: DashboardWidgetLayout{W: 3, H: 2}},
	}}
	for _, d := range []Dashboard{b, a} {
		if _, err := s.SaveDashboard(ctx, d); err != nil {
			t.Fatalf("save %s: %v", d.Slug, err)
		}
	}
	got, err := s.DashboardHeadlines(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, h := range got {
		ids = append(ids, h.Dashboard+"/"+h.Widget.ID)
	}
	if want := "a/one b/left b/right b/late"; strings.Join(ids, " ") != want {
		t.Fatalf("order = %q, want %q", strings.Join(ids, " "), want)
	}
	h := got[1]
	if h.DashboardTitle != "B" || h.Dataset.Name != "d1" || h.Dataset.SQL != "SELECT 1" ||
		len(h.Controls) != 1 || h.Controls[0].Name != "tr" || !h.Widget.Headline {
		t.Fatalf("headline carries wrong data: %+v", h)
	}
}

func TestDashboardHeadlinesNoneAndMissingDataset(t *testing.T) {
	s := dashService(t, &fakeProvider{})
	ctx := context.Background()
	got, err := s.DashboardHeadlines(ctx)
	if err != nil || got == nil || len(got) != 0 {
		t.Fatalf("empty workspace = %v / %v, want empty non-nil", got, err)
	}
	// A widget naming a missing dataset cannot be saved, so write the file
	// the way a hand edit would.
	data := []byte(`{"title":"X","datasets":[{"name":"d1","dir":"demo","sql":"SELECT 1"}],` +
		`"widgets":[{"id":"w","type":"table","dataset":"gone","headline":true,"layout":{"x":0,"y":0,"w":6,"h":2}}]}`)
	if err := s.dashboardStore().Save("x", data); err != nil {
		t.Fatal(err)
	}
	got, err = s.DashboardHeadlines(ctx)
	if err != nil || len(got) != 0 {
		t.Fatalf("missing dataset = %v / %v, want none", got, err)
	}
}

func TestHeadlinesSlugRefused(t *testing.T) {
	if validDashboardSlug("headlines") {
		t.Fatal(`slug "headlines" would shadow GET /dashboards/headlines`)
	}
	if !validDashboardSlug("headline") {
		t.Fatal(`slug "headline" is fine`)
	}
}
