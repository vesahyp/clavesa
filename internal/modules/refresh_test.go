package modules

import (
	"os"
	"path/filepath"
	"testing"
)

// Refresh leaves a workspace without the version alone, and rewrites an
// extracted tree whose stamp no longer matches the embedded modules.
func TestRefresh(t *testing.T) {
	ws := t.TempDir()
	if err := Refresh(ws, "v0.0.1"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(ExtractRoot(ws, "v0.0.1")); !os.IsNotExist(err) {
		t.Fatalf("Refresh extracted a version the workspace did not have: %v", err)
	}

	if err := Extract(ws, "v0.0.1"); err != nil {
		t.Fatal(err)
	}
	versions := filepath.Join(ExtractRoot(ws, "v0.0.1"), "transform", "aws", "versions.tf")
	if err := os.WriteFile(versions, []byte("stale\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	stamp := filepath.Join(ExtractRoot(ws, "v0.0.1"), ".embedded_sha")
	if err := os.WriteFile(stamp, []byte("old-build\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := Refresh(ws, "v0.0.1"); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(versions)
	if err != nil {
		t.Fatal(err)
	}
	want, err := FS.ReadFile("files/transform/aws/versions.tf")
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(want) {
		t.Fatalf("Refresh did not rewrite the stale module:\n%s", got)
	}
}
