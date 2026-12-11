package service

import (
	"strings"
	"testing"
)

func TestExtractRules(t *testing.T) {
	if got := hostOnly("https://user@www.Google.com:443/search?q=me"); got != "www.google.com" {
		t.Errorf("hostOnly: %q", got)
	}
	if got := hostOnly("google.fi"); got != "google.fi" {
		t.Errorf("hostOnly plain: %q", got)
	}
	for _, bad := range []string{"https%3a%2f%2fwww.google.com%2fsearch%3fq%3dme", "q=me&x=1", "a b.com"} {
		if got := hostOnly(bad); got != "" {
			t.Errorf("hostOnly(%q) = %q, want nothing", bad, got)
		}
	}
	if got := pathOnly("/auto/1?em=a@b.fi#top"); got != "/auto/1" {
		t.Errorf("pathOnly: %q", got)
	}
	for in, want := range map[string]string{"%2Fyhteystiedot%2F": "/yhteystiedot/", "%2Fa%3Fem%3Dx%40y.fi": "/a", "%2F%zz": "%2F%zz", "/a%20b": "/a%20b"} {
		if got := pathOnly(in); got != want {
			t.Errorf("pathOnly(%q) = %q, want %q", in, got, want)
		}
	}
	allow := map[string]bool{"carId": true}
	if got := allowedProps(`{"carId":"15","em":"a@b.fi","n":3}`, allow); got != `{"carId":"15"}` {
		t.Errorf("allowedProps: %q", got)
	}
	if got := allowedProps(`{"em":"a@b.fi"}`, nil); got != "" {
		t.Errorf("allowedProps with no allowlist: %q", got)
	}
	k := []byte(strings.Repeat("k", 32))
	a, b := keyed(k, "visitor-1"), keyed([]byte(strings.Repeat("j", 32)), "visitor-1")
	if a == b || a == "visitor-1" || len(a) != 20 || keyed(k, "visitor-1") != a {
		t.Errorf("keyed: %q %q", a, b)
	}
}

func TestReadyExtractSQL(t *testing.T) {
	if readyExtractSQL("db", "orders", true) != "" {
		t.Error("orders is not a Ready table")
	}
	if readyExtractSQL("db; DROP", "fact_events", true) != "" {
		t.Error("an unsafe database name passed")
	}
	for _, tbl := range []string{"fact_events", "events_typed"} {
		sql := readyExtractSQL("clavesa_x__y", tbl, true)
		if sql == "" {
			t.Fatalf("%s: no SQL", tbl)
		}
		for _, banned := range []string{"user_agent", "c_ip", " ua"} {
			if strings.Contains(sql, banned) {
				t.Errorf("%s selects %q", tbl, banned)
			}
		}
	}
	if got := sourceSlug("fact_events", "www.ecarbrowser.fi"); got != "fact-events-www-ecarbrowser-fi" {
		t.Errorf("sourceSlug: %q", got)
	}
}
