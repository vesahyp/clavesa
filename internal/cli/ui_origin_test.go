package cli

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// serveUI serves localUIHandler: the same-origin guard over the whole
// handler, so it covers the one-workspace routes (/api/...) and the
// --workspaces routes (/w/<slug>/api/...) alike, and reads
// CLAVESA_UI_ALLOWED_ORIGINS.
func TestLocalUIHandlerGuardsEveryMode(t *testing.T) {
	t.Setenv("CLAVESA_UI_ALLOWED_ORIGINS", "http://localhost:5173")
	ran := 0
	h := localUIHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ran++
		w.WriteHeader(http.StatusNoContent)
	}), defaultUIAddr)
	for _, path := range []string{"/api/credentials/google/start", "/w/site/api/sources", "/api/workspace/aws-profile"} {
		for _, tc := range []struct {
			origin string
			want   int
		}{
			{"https://evil.example", http.StatusForbidden},
			{"http://localhost:8080", http.StatusNoContent},
			{"http://localhost:5173", http.StatusNoContent},
			{"", http.StatusNoContent},
		} {
			before := ran
			req := httptest.NewRequest(http.MethodPost, path, nil)
			req.Host = "localhost:8080"
			if tc.origin != "" {
				req.Header.Set("Origin", tc.origin)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			if w.Code != tc.want {
				t.Errorf("POST %s Origin %q: %d, want %d", path, tc.origin, w.Code, tc.want)
			}
			if (tc.want == http.StatusForbidden) == (ran != before) {
				t.Errorf("POST %s Origin %q: handler ran %d times", path, tc.origin, ran-before)
			}
		}
	}
	// A rebinding page reads: Host is its own name, no Origin on a GET.
	req := httptest.NewRequest(http.MethodGet, "/api/credentials", nil)
	req.Host = "evil.example:8080"
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusForbidden {
		t.Errorf("GET with Host evil.example: %d, want 403", w.Code)
	}
}

// CLAVESA_ADDR: unset and an empty host listen on loopback only; an
// explicit host is kept.
func TestResolveUIAddr(t *testing.T) {
	for _, tc := range []struct{ env, want string }{
		{"", "127.0.0.1:8080"},
		{"  ", "127.0.0.1:8080"},
		{":8765", "127.0.0.1:8765"},
		{"127.0.0.1:9000", "127.0.0.1:9000"},
		{"localhost:9000", "localhost:9000"},
		{"0.0.0.0:8080", "0.0.0.0:8080"},
		{"192.168.1.10:8080", "192.168.1.10:8080"},
		{"[::1]:8080", "[::1]:8080"},
		{"[::]:8080", "[::]:8080"},
	} {
		got, err := resolveUIAddr(tc.env)
		if err != nil || got != tc.want {
			t.Errorf("resolveUIAddr(%q) = %q, %v; want %q", tc.env, got, err, tc.want)
		}
	}
	for _, bad := range []string{"8080", "localhost", "127.0.0.1:"} {
		if got, err := resolveUIAddr(bad); err == nil {
			t.Errorf("resolveUIAddr(%q) = %q, want an error", bad, got)
		}
	}
}

func TestUIURLAndListenHost(t *testing.T) {
	for _, tc := range []struct{ addr, url, listen string }{
		{"127.0.0.1:8080", "http://127.0.0.1:8080/", ""},
		{"localhost:8080", "http://localhost:8080/", ""},
		{"[::1]:8080", "http://[::1]:8080/", ""},
		{"0.0.0.0:8080", "http://localhost:8080/", "0.0.0.0"},
		{"[::]:8080", "http://localhost:8080/", "::"},
		{"192.168.1.10:8080", "http://192.168.1.10:8080/", "192.168.1.10"},
	} {
		if got := uiURL(tc.addr); got != tc.url {
			t.Errorf("uiURL(%q) = %q, want %q", tc.addr, got, tc.url)
		}
		if got := listenHost(tc.addr); got != tc.listen {
			t.Errorf("listenHost(%q) = %q, want %q", tc.addr, got, tc.listen)
		}
	}
}
