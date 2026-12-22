package dashboardsql

import "testing"

func TestExpandPlaceholdersValues(t *testing.T) {
	for _, v := range []string{"", "tennis.tienoo.com", "2026-12-22T07:00:00+02:00", "shop · app", "Jyväskylä", "東京"} {
		got, err := ExpandPlaceholders("x = {{ a }}", map[string]string{"a": v})
		if err != nil || got != "x = '"+v+"'" {
			t.Errorf("%q: %q, %v", v, got, err)
		}
	}
	for _, v := range []string{"a'b", `a\b`, `a"b`, "a;b", "a`b", "${env:HOME}", "{{b}}", "a\nb", "a\x00b", "a\u2019b", "a(b)", "a\xffb"} {
		if got, err := ExpandPlaceholders("x = {{a}}", map[string]string{"a": v, "b": "1"}); err == nil {
			t.Errorf("%q was accepted: %q", v, got)
		}
	}
}
