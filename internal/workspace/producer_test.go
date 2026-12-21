package workspace

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeTestManifest(t *testing.T, dir, body string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "clavesa.json"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}

// A kind=workspace source finds its producer by the name in clavesa.json,
// through a link in the workspaces root, and never finds itself.
func TestFindProducer(t *testing.T) {
	base := t.TempDir()
	prod := filepath.Join(base, "repo-a", "analytics")
	writeTestManifest(t, prod, `{"name":"producer-ws","cloud":"aws","version":1,"catalog":"clavesa_producer_ws","system_catalog":"clavesa_producer_ws_system"}`)
	cons := filepath.Join(base, "consumer")
	writeTestManifest(t, cons, `{"name":"consumer","cloud":"aws","version":1,"catalog":"clavesa_consumer","system_catalog":"clavesa_consumer_system","workspaces_root":"links"}`)
	links := filepath.Join(cons, "links")
	if err := os.MkdirAll(links, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(prod, filepath.Join(links, "a")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(cons, filepath.Join(links, "self")); err != nil {
		t.Fatal(err)
	}
	t.Setenv(WorkspacesRootEnv, "")

	p, err := FindProducer(cons, "producer-ws")
	if err != nil {
		t.Fatalf("FindProducer: %v", err)
	}
	real, _ := filepath.EvalSymlinks(prod)
	if p.Path != real {
		t.Errorf("Path = %s, want the real path %s", p.Path, real)
	}
	if got, want := p.LocalTableDir("traffic.daily"), filepath.Join(real, ".clavesa", "warehouse", "clavesa_producer_ws", "traffic", "daily"); got != want {
		t.Errorf("LocalTableDir = %s, want %s", got, want)
	}
	if got := p.GlueTable("traffic.daily"); got != "clavesa_producer_ws__traffic.daily" {
		t.Errorf("GlueTable = %s", got)
	}
	if _, err := FindProducer(cons, "consumer"); err == nil {
		t.Error("FindProducer found the workspace itself")
	}
	if _, err := FindProducer(cons, "missing"); err == nil || !strings.Contains(err.Error(), "producer-ws") {
		t.Errorf("FindProducer(missing) = %v, want an error listing the workspaces found", err)
	}

	// The env wins; no root at all says how to set one.
	t.Setenv(WorkspacesRootEnv, filepath.Join(base, "nowhere"))
	if _, err := FindProducer(cons, "producer-ws"); err == nil {
		t.Error("the env root should win over workspaces_root")
	}
	t.Setenv(WorkspacesRootEnv, "")
	writeTestManifest(t, cons, `{"name":"consumer","cloud":"aws","version":1,"catalog":"clavesa_consumer","system_catalog":"clavesa_consumer_system"}`)
	if _, err := FindProducer(cons, "producer-ws"); err == nil || !strings.Contains(err.Error(), "workspaces_root") {
		t.Errorf("no root: %v, want an error naming workspaces_root", err)
	}
}
