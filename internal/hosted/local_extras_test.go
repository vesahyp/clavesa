package hosted

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/vesahyp/clavesa/internal/observability"
	"github.com/vesahyp/clavesa/internal/service"
	"github.com/vesahyp/clavesa/internal/wsdeps"
)

// extrasSummary publishes the fixture workspace with a source registry, a
// notebook, runner requirements and a credentials file, as the Mac does
// (ADR-046 point 4), with sample rows in the snapshot.
func extrasSummary(t *testing.T) (*service.WorkspaceSummary, []byte, string) {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Second)
	ws := localFixture(t, now)
	put := func(rel, body string) {
		p := filepath.Join(ws, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	put(".clavesa/sources/feed.json", `{"name":"feed","kind":"http","url":"https://example.com/data.csv?api_key=SECRETKEY#frag","credentials":"feed-key"}`)
	put(".clavesa/credentials/feed-key.json", `{"name":"feed-key","value":"CREDVALUE"}`)
	put("notebooks/explore.ipynb", `{"cells":[{"cell_type":"code","source":["1+1"],"outputs":[{"output_type":"stream","name":"stdout","text":["`+ws+`/orders/x"]}],"metadata":{},"execution_count":1,"id":"c1"}],"metadata":{},"nbformat":4,"nbformat_minor":5}`)
	put(".clavesa/runner-requirements.txt", "pandas==2.2.0\n")
	put("orders/sql/agg.sql", "SELECT 42 AS answer\n")

	deps := wsdeps.New(context.Background(), ws, wsdeps.Options{})
	t.Cleanup(deps.Close)
	// An attached http source puts its full URL into orchestration.tf, in
	// this form (service.TestSyncOrchestrationEmitsHTTPSourceDescriptor):
	// the published .tf must not carry its query (review of v2.35.0,
	// finding 2).
	put("orders/orchestration.tf", `module "orchestration" {
  transforms = {
    events = { inputs = { raw = { kind = "http", url = "https://user:pw@example.com/data.csv?api_key=SECRETKEY#frag", format = "csv" } } }
  }
}
`)
	sum, err := deps.Svc.WorkspaceSummary(context.Background(), service.WorkspaceSummaryQuery{Now: now})
	if err != nil {
		t.Fatal(err)
	}
	sum.Drill = deps.Svc.SummaryDrill(context.Background(), sum)
	if sum.Drill.Snapshot == nil {
		sum.Drill.Snapshot = &service.DrillSnapshot{At: now.Format(time.RFC3339)}
	}
	sum.Drill.Snapshot.Samples = map[string]*observability.SampleTableResult{
		"clavesa_local_ws__orders.events": {
			Columns:  []observability.SampleTableColumn{{Name: "id", Type: "bigint"}},
			Rows:     [][]string{{"1"}, {"2"}, {"3"}},
			RowCount: 3, Truncated: true,
		},
	}
	body, err := json.Marshal(sum)
	if err != nil {
		t.Fatal(err)
	}
	return sum, body, ws
}

// TestLocalExtraRoutes: the registry, lineage, runner requirements,
// notebooks and sample rows answer from the published summary; no
// credential and no secret URL query is in them or in the published bytes.
func TestLocalExtraRoutes(t *testing.T) {
	sum, body, ws := extrasSummary(t)
	for k := range sum.Drill.Tree {
		if strings.Contains(k, "credential") {
			t.Errorf("tree holds %s", k)
		}
	}
	for _, secret := range []string{"SECRETKEY", "CREDVALUE", "user:pw", ws} {
		if strings.Contains(string(body), secret) {
			t.Errorf("published bytes hold %q", secret)
		}
	}
	if got := sum.Drill.Tree["orders/orchestration.tf"]; !strings.Contains(got, `url = "https://example.com/data.csv", format = "csv"`) {
		t.Errorf("published orchestration.tf = %q, want the URL without query, fragment and user info", got)
	}
	hw, deps, err := OpenLocal(context.Background(), filepath.Join(t.TempDir(), "local-ws"), Entry{Name: "local-ws", Kind: KindLocal}, body)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(deps.Close)

	get := func(path string) (int, string) {
		rec := httptest.NewRecorder()
		hw.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		return rec.Code, rec.Body.String()
	}
	for path, want := range map[string]string{
		"/sources":                     `"feed"`,
		"/sources/feed":                "https://example.com/data.csv",
		"/notebooks":                   "explore",
		"/notebooks/explore":           "1+1",
		"/runner/requirements":         "pandas==2.2.0",
		"/pipeline/lineage?dir=orders": `"edges"`,
		"/pipeline/script?dir=orders&path=sql/agg.sql": "SELECT 42 AS answer",
		"/data/table?catalog_db=clavesa_local_ws__orders&catalog_table=events&dir=orders&limit=100": `"rows"`,
	} {
		code, b := get(path)
		if code != http.StatusOK || !strings.Contains(b, want) {
			t.Errorf("GET %s: %d %s", path, code, b)
		}
		for _, secret := range []string{"SECRETKEY", "CREDVALUE", ws} {
			if strings.Contains(b, secret) {
				t.Errorf("GET %s names %q", path, secret)
			}
		}
	}
	// The sample is cut to the limit asked, and marked truncated.
	_, b := get("/data/table?catalog_db=clavesa_local_ws__orders&catalog_table=events&dir=orders&limit=2")
	var res struct {
		Rows      [][]string `json:"rows"`
		Truncated bool       `json:"truncated"`
	}
	if err := json.Unmarshal([]byte(b), &res); err != nil || len(res.Rows) != 2 || !res.Truncated {
		t.Errorf("limit 2: %s", b)
	}
	// A table with no published sample, credentials, the source preview and
	// every write stay refused.
	for path, want := range map[string]int{
		"/data/table?catalog_db=x&catalog_table=y&dir=orders": http.StatusInternalServerError,
		"/credentials":                    http.StatusNotFound,
		"/sources/feed/preview":           http.StatusNotFound,
		"/notebooks/explore/cells/c1/run": http.StatusNotFound,
	} {
		if code, b := get(path); code != want {
			t.Errorf("GET %s: %d, want %d: %s", path, code, want, b)
		}
	}
	for _, m := range []string{http.MethodPut, http.MethodPost, http.MethodDelete} {
		rec := httptest.NewRecorder()
		hw.Handler.ServeHTTP(rec, httptest.NewRequest(m, "/sources/feed", strings.NewReader("{}")))
		if rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s /sources/feed: %d", m, rec.Code)
		}
	}
}
