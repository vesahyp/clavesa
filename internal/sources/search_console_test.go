package sources

import (
	"strings"
	"testing"
)

func TestSearchConsoleValidation(t *testing.T) {
	t.Parallel()
	base := func() Spec {
		return Spec{Name: "search", Kind: KindSearchConsole, SiteURL: "sc-domain:example.com", Credentials: "gsc"}
	}
	cases := []struct {
		name    string
		mutate  func(*Spec)
		wantErr string
	}{
		{"domain property", func(s *Spec) {}, ""},
		{"url prefix property", func(s *Spec) { s.SiteURL = "https://www.example.com/" }, ""},
		{"http prefix", func(s *Spec) { s.SiteURL = "http://example.com/" }, ""},
		{"search type", func(s *Spec) { s.SearchType = "discover" }, ""},
		{"start all", func(s *Spec) { s.StartFrom = "all" }, ""},
		{"start date", func(s *Spec) { s.StartFrom = "2026-01-31" }, ""},
		{"no site", func(s *Spec) { s.SiteURL = "" }, "site_url"},
		{"bare domain", func(s *Spec) { s.SiteURL = "example.com" }, "site_url"},
		{"empty domain", func(s *Spec) { s.SiteURL = "sc-domain:" }, "site_url"},
		{"bad type", func(s *Spec) { s.SearchType = "shopping" }, "search_type"},
		{"start now", func(s *Spec) { s.StartFrom = "now" }, "start_from"},
		{"bad date", func(s *Spec) { s.StartFrom = "2026-13-01" }, "start_from"},
		{"no credentials", func(s *Spec) { s.Credentials = "" }, "credentials is required"},
		{"format", func(s *Spec) { s.Format = "json" }, "takes only"},
		{"url", func(s *Spec) { s.URL = "https://x" }, "takes only"},
		{"partitions", func(s *Spec) { s.Partitions = []string{"d"} }, "takes only"},
		{"stream", func(s *Spec) { s.Stream = "s" }, "takes only"},
	}
	for _, c := range cases {
		s := base()
		c.mutate(&s)
		s.normalize()
		err := s.validate()
		if c.wantErr == "" && err != nil {
			t.Errorf("%s: %v", c.name, err)
		}
		if c.wantErr != "" && (err == nil || !strings.Contains(err.Error(), c.wantErr)) {
			t.Errorf("%s: err = %v, want %q", c.name, err, c.wantErr)
		}
	}
}

func TestSearchConsoleFieldsRefusedOnOtherKinds(t *testing.T) {
	t.Parallel()
	for _, s := range []Spec{
		{Name: "a", Kind: "http", URL: "https://x/a.json", Format: "json", SiteURL: "sc-domain:x"},
		{Name: "b", Kind: "s3", Bucket: "b", Format: "json", SearchType: "web"},
		{Name: "c", Kind: KindKinesis, Stream: "s", SiteURL: "sc-domain:x"},
	} {
		if err := s.validate(); err == nil || !strings.Contains(err.Error(), "only valid for kind=search-console") {
			t.Errorf("%s (%s): err = %v", s.Name, s.Kind, err)
		}
	}
}

func TestSearchConsoleAddDefaultsWeb(t *testing.T) {
	t.Parallel()
	st := New(t.TempDir())
	if err := st.Add(Spec{Name: "search", Kind: KindSearchConsole, SiteURL: "sc-domain:example.com", Credentials: "gsc"}); err != nil {
		t.Fatal(err)
	}
	got, err := st.Get("search")
	if err != nil || got.SearchType != "web" || got.SiteURL != "sc-domain:example.com" {
		t.Errorf("Get = %+v, %v", got, err)
	}
}

func TestSearchConsoleDescriptor(t *testing.T) {
	t.Parallel()
	d := SearchConsoleDescriptor(Spec{SiteURL: "sc-domain:x"}, nil)
	if d["kind"] != "search_console" || d["start_from"] != "all" || d["search_type"] != "web" || d["site_url"] != "sc-domain:x" {
		t.Errorf("descriptor = %v", d)
	}
	if _, ok := d["credentials"]; ok {
		t.Error("nil credential still set")
	}
	d = SearchConsoleDescriptor(Spec{SiteURL: "sc-domain:x", StartFrom: "2026-01-01"}, map[string]any{"kind": "google-oauth"})
	if d["start_from"] != "2026-01-01" || d["credentials"] == nil {
		t.Errorf("descriptor = %v", d)
	}
}
