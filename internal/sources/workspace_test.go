package sources

import (
	"strings"
	"testing"
)

// A kind=workspace source names the producing workspace and its
// <schema>.<table> (ADR-046 point 7); nothing else.
func TestWorkspaceKind(t *testing.T) {
	t.Parallel()
	st := New(t.TempDir())
	spec := Spec{Name: "daily", Kind: KindWorkspace, Workspace: "producer-ws", Table: "traffic.daily"}
	if err := st.Add(spec); err != nil {
		t.Fatalf("Add: %v", err)
	}
	got, err := st.Get("daily")
	if err != nil || got.Workspace != "producer-ws" || got.Table != "traffic.daily" || got.Kind != KindWorkspace {
		t.Fatalf("Get = %#v / %v", got, err)
	}

	for _, c := range []struct {
		name string
		spec Spec
		want string
	}{
		{"no workspace", Spec{Name: "a", Kind: KindWorkspace, Table: "s.t"}, "workspace"},
		{"bad workspace", Spec{Name: "a", Kind: KindWorkspace, Workspace: "Bad/Name", Table: "s.t"}, "workspace"},
		{"three parts", Spec{Name: "a", Kind: KindWorkspace, Workspace: "p", Table: "c.s.t"}, "<schema>.<table>"},
		{"one part", Spec{Name: "a", Kind: KindWorkspace, Workspace: "p", Table: "t"}, "<schema>.<table>"},
		{"url too", Spec{Name: "a", Kind: KindWorkspace, Workspace: "p", Table: "s.t", URL: "https://x"}, "only a workspace and a table"},
		{"credentials too", Spec{Name: "a", Kind: KindWorkspace, Workspace: "p", Table: "s.t", Credentials: "c"}, "only a workspace and a table"},
		{"workspace on http", Spec{Name: "a", Kind: "http", URL: "https://x/y.csv", Workspace: "p"}, "only valid for kind=workspace"},
	} {
		err := c.spec.validate()
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: validate = %v, want an error naming %q", c.name, err, c.want)
		}
	}
}
