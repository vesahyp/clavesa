package service

import (
	"context"
	"fmt"
	"os"
	"sort"
)

// DashboardHeadline is one headline widget (ADR-045) with what a client
// needs to draw it: its dashboard, the dataset it reads, and the
// dashboard's controls, so control defaults resolve as the dashboard page
// does.
type DashboardHeadline struct {
	Dashboard      string             `json:"dashboard"`
	DashboardTitle string             `json:"dashboard_title"`
	Widget         DashboardWidget    `json:"widget"`
	Dataset        DashboardDataset   `json:"dataset"`
	Controls       []DashboardControl `json:"controls,omitempty"`
}

// DashboardHeadlines lists the widgets marked `headline` across the
// workspace's dashboards: dashboards in slug order, each one's headline
// widgets by layout (y, then x, then declaration order). A widget whose
// dataset is missing is skipped. There is no cap here; clients choose one.
func (s *Service) DashboardHeadlines(ctx context.Context) ([]DashboardHeadline, error) {
	list, err := s.ListDashboards(ctx)
	if err != nil {
		return nil, err
	}
	out := []DashboardHeadline{}
	for _, sum := range list {
		d, err := s.GetDashboard(ctx, sum.Slug)
		if err != nil {
			fmt.Fprintf(os.Stderr, "clavesa: skip dashboard %q in headlines: %v\n", sum.Slug, err)
			continue
		}
		datasets := map[string]DashboardDataset{}
		for _, ds := range d.Datasets {
			datasets[ds.Name] = ds
		}
		var ws []DashboardWidget
		for _, w := range d.Widgets {
			if !w.Headline {
				continue
			}
			if _, ok := datasets[w.Dataset]; !ok {
				continue
			}
			ws = append(ws, w)
		}
		sort.SliceStable(ws, func(i, j int) bool {
			if ws[i].Layout.Y != ws[j].Layout.Y {
				return ws[i].Layout.Y < ws[j].Layout.Y
			}
			return ws[i].Layout.X < ws[j].Layout.X
		})
		for _, w := range ws {
			out = append(out, DashboardHeadline{
				Dashboard:      d.Slug,
				DashboardTitle: d.Title,
				Widget:         w,
				Dataset:        datasets[w.Dataset],
				Controls:       d.Controls,
			})
		}
	}
	return out, nil
}
