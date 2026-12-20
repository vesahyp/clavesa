//go:build integration

package integration

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// `dashboards headlines` lists the widgets marked "headline": true after
// `dashboards apply` (ADR-045), as a table and as JSON.
func TestDashboardsHeadlines(t *testing.T) {
	ws := newWorkspace(t)
	run(t, "workspace", "init", "test-ws", "--workspace", ws)
	if out := run(t, "dashboards", "headlines", "--workspace", ws); !strings.Contains(out, "No headline widgets") {
		t.Errorf("empty: %q", out)
	}
	spec := `{"title":"Traffic","datasets":[{"name":"d","dir":"p","sql":"SELECT 1 AS n"}],"widgets":[` +
		`{"id":"plain","type":"big_number","title":"Plain","dataset":"d","value_field":"n","layout":{"x":0,"y":0,"w":3,"h":2}},` +
		`{"id":"main","type":"big_number","title":"Main number","dataset":"d","value_field":"n","headline":true,"layout":{"x":3,"y":0,"w":3,"h":2}}]}`
	file := filepath.Join(t.TempDir(), "traffic.json")
	if err := os.WriteFile(file, []byte(spec), 0o644); err != nil {
		t.Fatal(err)
	}
	run(t, "dashboards", "apply", file, "--workspace", ws)
	out := run(t, "dashboards", "headlines", "--workspace", ws)
	if !strings.Contains(out, "main") || !strings.Contains(out, "Main number") || strings.Contains(out, "plain") {
		t.Errorf("table: %q", out)
	}
	var got struct {
		Headlines []struct {
			Dashboard string `json:"dashboard"`
			Widget    struct {
				ID       string `json:"id"`
				Headline bool   `json:"headline"`
			} `json:"widget"`
			Dataset struct {
				Name string `json:"name"`
			} `json:"dataset"`
		} `json:"headlines"`
	}
	if err := json.Unmarshal([]byte(run(t, "dashboards", "headlines", "--json", "--workspace", ws)), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Headlines) != 1 || got.Headlines[0].Widget.ID != "main" || !got.Headlines[0].Widget.Headline || got.Headlines[0].Dataset.Name != "d" {
		t.Errorf("json: %+v", got)
	}
}
