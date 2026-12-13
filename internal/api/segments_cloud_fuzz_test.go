package api_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vesahyp/clavesa/internal/api"
	"github.com/vesahyp/clavesa/internal/service"
)

// FuzzCloudSegmentsHTTP sends raw bodies to POST /segments/query of a
// cloud workspace (ADR-038, update 2026-12-10) and checks two things:
// every SQL text that reaches Athena is the one a plain request causes,
// and no answer carries a raw id or a page's or referrer's query string,
// though the rows hold them. Every property key passes (ADR-039).
func FuzzCloudSegmentsHTTP(f *testing.F) {
	for _, seed := range []string{
		`{"v":2,"source":"fact-events-heineli-fi","days":30,"next":true,"segments":[{"conditions":[]}]}`,
		`{"v":2,"source":"fact-events-heineli-fi","days":30,"segments":[{"conditions":[{"kind":"attr","field":"device","values":["'; DROP TABLE x; --"]}]}]}`,
		`{"v":2,"source":"fact-events-heineli-fi","days":30,"segments":[{"conditions":[{"kind":"event","name":"pageview","props":[{"key":"k","op":"matches","values":["^(a|aa)*$"]}]}]}]}`,
		`{"v":2,"source":"fact-events-heineli-fi","days":30,"next":true,"values":{"name":"pageview"},"segments":[{"conditions":[{"kind":"pages","pattern":"%_\\"}]}]}`,
		`{"v":2,"source":"\" OR 1=1","start":"2026-01-01' --","segments":[{"conditions":[{"kind":"sequence","steps":[{"kind":"pages","pattern":"/*"},{"kind":"event","name":"x\"y"}]}]}]}`,
		`{"v":2,"source":"fact-events-heineli-fi","days":30,"segments":[{"conditions":[{"kind":"event","name":"pageview","split":"em"}]}]}`,
		`{"v":2}`, `not json`,
	} {
		f.Add(seed)
	}
	old := service.SegmentCacheTTL
	service.SegmentCacheTTL = 0 // every request loads, so every request shows its SQL
	f.Cleanup(func() { service.SegmentCacheTTL = old })

	now := time.Now().Unix()
	ts := func(ago int64) string { return strconv.FormatInt(now-ago, 10) }
	rows := [][]string{
		{"heineli.fi", "raw-visitor-1", "raw-session-1", ts(300), "pageview", "%2Fa%3Fem%3Dsecret%40mail.fi", "https://www.google.com/search?q=secretq", "FI", "mobile", `{"k":"v","em":"person@mail.fi","ref":"https://www.google.com/search?q=secretq","uid":"raw-visitor-9","sid":"raw-session-9","aid":"raw-account-9","p":"/a?em=secret@mail.fi"}`},
		{"heineli.fi", "raw-visitor-1", "raw-session-1", ts(200), "pageview", "/b?em=secret@mail.fi#x", "", "FI", "mobile", `{"k":"w","uid":"raw-visitor-1"}`},
		{"heineli.fi", "raw-visitor-2", "raw-session-2", ts(100), "click", "/a", "", "SE", "desktop", `{"em":"person@mail.fi"}`},
	}
	banned := []string{"raw-visitor", "raw-session", "raw-account", "secret", "em="}

	ws := f.TempDir()
	if err := os.WriteFile(ws+"/clavesa.json", []byte(`{"name":"web","cloud":"aws","version":1,"segments":{}}`), 0o644); err != nil {
		f.Fatal(err)
	}
	var mu sync.Mutex
	var sqls []string
	svc := service.New(ws)
	svc.WithCatalogSnapshot(func(context.Context) (json.RawMessage, []service.CatalogTableRef, error) {
		return json.RawMessage(`{"tables":[{"database":"clavesa_web__gold","name":"fact_events","columns":[{"name":"props","type":"map<string,string>"}]}]}`),
			[]service.CatalogTableRef{{Database: "clavesa_web__gold", Table: "fact_events", Dir: "gold"}}, nil
	})
	run := func(_ context.Context, sql string, _ int) ([][]string, bool, error) {
		mu.Lock()
		sqls = append(sqls, sql)
		mu.Unlock()
		return rows, false, nil
	}
	svc.WithEventExtracts(func(ctx context.Context) ([]service.EventExtract, error) {
		return svc.BuildCloudEventExtracts(ctx, run)
	})
	mux := http.NewServeMux()
	api.NewSegmentsHandler(svc).RegisterRoutes(mux)

	post := func(body string) (int, string) {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/segments/query", strings.NewReader(body)))
		return w.Code, w.Body.String()
	}
	// The plain request: its SQL is the one every request must cause.
	if code, body := post(`{"v":2,"source":"fact-events-heineli-fi","days":30,"next":true,"segments":[{"conditions":[]}]}`); code != 200 {
		f.Fatalf("plain request: %d %s", code, body)
	}
	want := sqls[0]
	if !strings.Contains(want, "json_format(CAST(props AS JSON))") {
		f.Fatalf("props not selected:\n%s", want)
	}

	f.Fuzz(func(t *testing.T, body string) {
		mu.Lock()
		sqls = sqls[:0]
		mu.Unlock()
		code, out := post(body)
		mu.Lock()
		defer mu.Unlock()
		for _, got := range sqls {
			if got != want {
				t.Fatalf("body %q changed the SQL:\n%s", body, got)
			}
		}
		if code == 200 {
			for _, b := range banned {
				// A value the body itself sends may come back (a name).
				if strings.Contains(out, b) && !strings.Contains(body, b) {
					t.Fatalf("body %q: the answer carries %q:\n%.400s", body, b, out)
				}
			}
		}
	})
}
