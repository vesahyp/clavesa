package service

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/vesahyp/clavesa/internal/segments"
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
	if got := eventProps(`{"carId":"15","em":"a@b.fi","n":3}`); got != `{"carId":"15","em":"a@b.fi","n":"3"}` {
		t.Errorf("eventProps: %q (every key, values as strings)", got)
	}
	if got := eventProps(`{"v":"` + strings.Repeat("x", segments.MaxValueLen+5) + `"}`); len(got) != len(`{"v":""}`)+segments.MaxValueLen {
		t.Errorf("eventProps: a long value is not cut: %d", len(got))
	}
	if got := eventProps(`{"who":"u1","visit":"s1","v":"fi"}`, "u1", "s1"); got != `{"v":"fi"}` {
		t.Errorf("eventProps: a raw id passed: %q", got)
	}
	if got := eventProps(`{"uid":"other","sid":"other","aid":"cognito-sub","t":1,"e":"lang","p":"/a","v":"fi"}`); got != `{"v":"fi"}` {
		t.Errorf("eventProps: a dropped key passed: %q", got)
	}
	if got := eventProps(`{"ref":"https://www.Google.com/search?q=me"}`); got != `{"ref":"www.google.com"}` {
		t.Errorf("eventProps: ref is not cut to its host: %q", got)
	}
	if got := eventProps(`{"ref":"q=me&x=1"}`); got != "" {
		t.Errorf("eventProps: a ref with no host passed: %q", got)
	}
	many := map[string]string{strings.Repeat("a", segments.MaxValueLen+5): "1"}
	for i := range maxPropKeys + 10 {
		many[fmt.Sprintf("k%02d", i)] = "1"
	}
	js, _ := json.Marshal(many)
	var kept map[string]string
	if err := json.Unmarshal([]byte(eventProps(string(js))), &kept); err != nil {
		t.Fatal(err)
	}
	if len(kept) != maxPropKeys {
		t.Errorf("eventProps: %d keys, want %d", len(kept), maxPropKeys)
	}
	if _, ok := kept[strings.Repeat("a", segments.MaxValueLen)]; !ok {
		t.Error("eventProps: a long key is not cut")
	}
	if got := eventProps(`not json`); got != "" {
		t.Errorf("eventProps(not json): %q", got)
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
