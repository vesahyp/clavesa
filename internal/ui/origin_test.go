package ui

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestSameOriginGuard_EveryWriteRoute walks the registered route table of
// one workspace and sends every non-GET route through the same-origin
// guard over stub handlers: a foreign Origin answers 403 and never
// reaches the handler; the server's own origin, no Origin header and an
// allowed extra origin reach it. A route added later is covered without
// a change here.
func TestSameOriginGuard_EveryWriteRoute(t *testing.T) {
	rec, _ := recordWorkspaceRoutes(t)
	stub := http.NewServeMux()
	reached := map[string]int{}
	for _, p := range rec.patterns {
		p := p
		stub.HandleFunc(p, func(w http.ResponseWriter, r *http.Request) {
			reached[p]++
			w.WriteHeader(http.StatusOK)
		})
	}
	const host = "localhost:8080"
	guarded := SameOriginGuard(stub, []string{"http://localhost:5173"}, "")

	cases := []struct {
		name   string
		origin string
		want   int
	}{
		{"foreign origin", "https://evil.example", http.StatusForbidden},
		{"own origin on another port", "http://localhost:9999", http.StatusForbidden},
		{"null origin", "null", http.StatusForbidden},
		{"own origin", "http://" + host, http.StatusOK},
		{"own origin, other case", "HTTP://LocalHost:8080", http.StatusOK},
		{"no origin", "", http.StatusOK},
		{"allowed extra origin", "http://localhost:5173/", http.StatusOK},
	}
	writes := 0
	for _, p := range rec.patterns {
		method, path := splitPattern(p)
		if isRead(method) {
			continue
		}
		writes++
		for _, tc := range cases {
			before := reached[p]
			req := httptest.NewRequest(method, concretePath(path), strings.NewReader(`{}`))
			req.Host = host
			if tc.origin != "" {
				req.Header.Set("Origin", tc.origin)
			}
			w := httptest.NewRecorder()
			guarded.ServeHTTP(w, req)
			if w.Code != tc.want {
				t.Errorf("%s, %s: status %d, want %d", p, tc.name, w.Code, tc.want)
				continue
			}
			got := reached[p] - before
			if tc.want == http.StatusForbidden {
				if got != 0 {
					t.Errorf("%s, %s: the handler ran", p, tc.name)
				}
				var body map[string]string
				if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || !strings.Contains(body["error"], "not from this server's own page") {
					t.Errorf("%s, %s: body %q is not the refusal", p, tc.name, w.Body.String())
				}
			} else if got != 1 {
				t.Errorf("%s, %s: the handler ran %d times, want 1", p, tc.name, got)
			}
		}
	}
	if writes < 40 {
		t.Errorf("only %d write routes found; the route table walk is missing routes", writes)
	}
}

// The Host check: every request, reads and writes, whose Host is not a
// loopback name, an allowed origin's host or the explicit listen host is
// refused before the handler runs (DNS rebinding). The route walk covers
// every registered route, reads included.
func TestSameOriginGuard_RefusalListsAllowedHosts(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {})
	h := SameOriginGuard(ok, []string{"http://dev.example:5173"}, "192.168.1.20:8080")
	req := httptest.NewRequest(http.MethodGet, "/pipelines", nil)
	req.Host = "evil.example:8080"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", rec.Code)
	}
	body := rec.Body.String()
	want := "answers only to 127.0.0.1, 192.168.1.20, [::1], dev.example, localhost ("
	if !strings.Contains(body, want) {
		t.Errorf("refusal = %s, want it to contain %q", body, want)
	}
}

func TestSameOriginGuard_HostAllowlist(t *testing.T) {
	rec, _ := recordWorkspaceRoutes(t)
	stub := http.NewServeMux()
	reached := 0
	for _, p := range rec.patterns {
		stub.HandleFunc(p, func(w http.ResponseWriter, r *http.Request) {
			reached++
			w.WriteHeader(http.StatusOK)
		})
	}
	guarded := SameOriginGuard(stub, []string{"http://dev.example:5173"}, "")

	cases := []struct {
		host string
		want int
	}{
		{"localhost:8080", http.StatusOK},
		{"LOCALHOST:8080", http.StatusOK},
		{"127.0.0.1:8080", http.StatusOK},
		{"[::1]:8080", http.StatusOK},
		{"localhost", http.StatusOK},
		{"dev.example:8080", http.StatusOK},
		{"evil.example:8080", http.StatusForbidden},
		{"evil.example", http.StatusForbidden},
		{"127.0.0.1.nip.io:8080", http.StatusForbidden},
		{"localhost.evil.example:8080", http.StatusForbidden},
		{"192.168.1.10:8080", http.StatusForbidden},
		{"", http.StatusForbidden},
	}
	reads, writes := 0, 0
	for _, p := range rec.patterns {
		method, path := splitPattern(p)
		if isRead(method) {
			reads++
		} else {
			writes++
		}
		for _, tc := range cases {
			before := reached
			req := httptest.NewRequest(method, concretePath(path), strings.NewReader(`{}`))
			req.Host = tc.host
			w := httptest.NewRecorder()
			guarded.ServeHTTP(w, req)
			if w.Code != tc.want {
				t.Errorf("%s, Host %q: status %d, want %d", p, tc.host, w.Code, tc.want)
				continue
			}
			ran := reached - before
			if tc.want == http.StatusForbidden {
				if ran != 0 {
					t.Errorf("%s, Host %q: the handler ran", p, tc.host)
				}
				var body map[string]string
				if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || !strings.Contains(body["error"], "DNS rebinding") {
					t.Errorf("%s, Host %q: body %q is not the refusal", p, tc.host, w.Body.String())
				}
			} else if ran != 1 {
				t.Errorf("%s, Host %q: the handler ran %d times, want 1", p, tc.host, ran)
			}
		}
	}
	if reads < 20 || writes < 40 {
		t.Errorf("only %d read and %d write routes found; the route table walk is missing routes", reads, writes)
	}
}

// A write from a rebinding page: its Origin and Host agree (both
// evil.example), so only the Host check stops it.
func TestSameOriginGuard_RebindingWriteRefused(t *testing.T) {
	ran := false
	g := SameOriginGuard(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { ran = true }), nil, "")
	req := httptest.NewRequest(http.MethodPost, "/api/pipeline", strings.NewReader(`{}`))
	req.Host = "evil.example:8080"
	req.Header.Set("Origin", "http://evil.example:8080")
	w := httptest.NewRecorder()
	g.ServeHTTP(w, req)
	if w.Code != http.StatusForbidden || ran {
		t.Errorf("rebinding write: status %d, handler ran %v; want 403 and not run", w.Code, ran)
	}
}

// The listen host widens the Host allowlist: an explicit host passes
// as itself; 0.0.0.0 lets any IP literal through (no DNS, no rebinding)
// but still no foreign name.
func TestSameOriginGuard_ListenHost(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	cases := []struct {
		listen, host string
		want         int
	}{
		{"192.168.1.10", "192.168.1.10:8080", http.StatusOK},
		{"192.168.1.10", "192.168.1.11:8080", http.StatusForbidden},
		{"mymac.lan", "MyMac.lan:8080", http.StatusOK},
		{"mymac.lan", "evil.example:8080", http.StatusForbidden},
		{"0.0.0.0", "192.168.1.11:8080", http.StatusOK},
		{"0.0.0.0", "[fe80::1]:8080", http.StatusOK},
		{"0.0.0.0", "evil.example:8080", http.StatusForbidden},
		{"0.0.0.0", "127.0.0.1.nip.io:8080", http.StatusForbidden},
		{"::", "10.0.0.2:8080", http.StatusOK},
		{"127.0.0.1", "192.168.1.10:8080", http.StatusForbidden},
	}
	for _, tc := range cases {
		g := SameOriginGuard(ok, nil, tc.listen)
		req := httptest.NewRequest(http.MethodGet, "/api/sources", nil)
		req.Host = tc.host
		w := httptest.NewRecorder()
		g.ServeHTTP(w, req)
		if w.Code != tc.want {
			t.Errorf("listen %q, Host %q: %d, want %d", tc.listen, tc.host, w.Code, tc.want)
		}
	}
}

// Reads pass whatever their Origin: the Origin check is about writes.
func TestSameOriginGuard_ReadsPass(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	g := SameOriginGuard(ok, nil, "")
	for _, m := range []string{http.MethodGet, http.MethodHead, http.MethodOptions} {
		req := httptest.NewRequest(m, "/api/sources", nil)
		req.Host = "localhost:8080"
		req.Header.Set("Origin", "https://evil.example")
		w := httptest.NewRecorder()
		g.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Errorf("%s with a foreign Origin: %d, want 200", m, w.Code)
		}
	}
}

func TestAllowedOriginsFromEnv(t *testing.T) {
	t.Setenv(AllowedOriginsEnv, " http://localhost:5173/ ,,HTTP://127.0.0.1:5173")
	got := AllowedOriginsFromEnv()
	if len(got) != 2 || got[0] != "http://localhost:5173" || got[1] != "http://127.0.0.1:5173" {
		t.Errorf("AllowedOriginsFromEnv = %q", got)
	}
}
