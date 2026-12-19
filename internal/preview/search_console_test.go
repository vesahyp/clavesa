package preview

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestSearchConsoleDockerArgs(t *testing.T) {
	ws := t.TempDir()
	credsDir := filepath.Join(ws, ".clavesa", "credentials")
	if err := os.MkdirAll(credsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CLAVESA_GOOGLE_ENDPOINT", "http://host.docker.internal:9999")
	t.Setenv("GSC_SECRET_TEST", "{}")

	args, err := SearchConsoleDockerArgs(context.Background(), ws, map[string]any{
		"kind": "search_console", "credentials": map[string]any{"kind": "google-oauth", "secret": "file:" + filepath.Join(credsDir, "gsc.secret")},
	})
	if err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(args, " ")
	if !strings.Contains(joined, "-v "+credsDir+":"+credsDir+":ro") {
		t.Errorf("credentials dir not mounted at its host path: %v", args)
	}
	if !slices.Contains(args, "CLAVESA_GOOGLE_ENDPOINT=http://host.docker.internal:9999") {
		t.Errorf("endpoint not forwarded: %v", args)
	}

	args, err = SearchConsoleDockerArgs(context.Background(), ws, map[string]any{
		"credentials": map[string]any{"secret": "env:GSC_SECRET_TEST"},
	})
	if err != nil || !slices.Contains(args, "GSC_SECRET_TEST={}") {
		t.Errorf("env: secret not forwarded: %v, %v", args, err)
	}
	if _, err := SearchConsoleDockerArgs(context.Background(), ws, map[string]any{
		"credentials": map[string]any{"secret": "env:GSC_UNSET_FOR_TEST"},
	}); err == nil {
		t.Error("unset env: secret accepted")
	}
}
