package service

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/vesahyp/clavesa/internal/preview"
	"github.com/vesahyp/clavesa/internal/sources"
	"github.com/vesahyp/clavesa/internal/workspace"
)

const gscARN = "arn:aws:secretsmanager:eu-north-1:111122223333:secret:clavesa/ws/gsc-AbCdEf"

func addGoogleCred(t *testing.T, svc *Service, name, secret string) {
	t.Helper()
	if _, err := svc.AddCredential(CredentialSpec{Name: name, Kind: "google-oauth", Secret: secret}); err != nil {
		t.Fatalf("AddCredential: %v", err)
	}
}

func TestDeleteCredentialRemovesConnectSecretFileOnly(t *testing.T) {
	t.Parallel()
	ws := t.TempDir()
	svc := New(ws)
	dir := filepath.Join(ws, ".clavesa", "credentials")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	// gsc: the file connect-google writes; own: a file the user manages.
	for _, f := range []string{"gsc.secret", "own.secret"} {
		if err := os.WriteFile(filepath.Join(dir, f), []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	addGoogleCred(t, svc, "gsc", "file:.clavesa/credentials/gsc.secret")
	addGoogleCred(t, svc, "other", "file:.clavesa/credentials/own.secret")
	for _, name := range []string{"gsc", "other"} {
		if _, err := svc.DeleteCredential(name, false); err != nil {
			t.Fatalf("DeleteCredential(%s): %v", name, err)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "gsc.secret")); !os.IsNotExist(err) {
		t.Errorf("gsc.secret still exists after delete (err %v)", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "own.secret")); err != nil {
		t.Errorf("own.secret was removed: %v", err)
	}
}

func TestAddSourceSearchConsoleNeedsGoogleCredential(t *testing.T) {
	t.Parallel()
	svc := New(t.TempDir())
	if _, err := svc.AddCredential(CredentialSpec{Name: "hdr", Kind: "header", HeaderName: "Authorization", Secret: "env:X"}); err != nil {
		t.Fatal(err)
	}
	addGoogleCred(t, svc, "gsc", "file:.clavesa/credentials/gsc.secret")

	_, err := svc.AddSource(SourceSpec{Name: "search", Kind: "search-console", SiteURL: "sc-domain:example.com", Credentials: "hdr"})
	if err == nil || !strings.Contains(err.Error(), "needs a google-oauth credential") {
		t.Errorf("header credential on search-console = %v, want refusal", err)
	}
	_, err = svc.AddSource(SourceSpec{Name: "search", Kind: "search-console", SiteURL: "sc-domain:example.com", Credentials: "missing"})
	if err == nil || !strings.Contains(err.Error(), "not registered") {
		t.Errorf("missing credential = %v, want not registered", err)
	}
	_, err = svc.AddSource(SourceSpec{Name: "api", Kind: "http", URL: "https://example.com/a.json", Credentials: "gsc"})
	if err == nil || !strings.Contains(err.Error(), "only a search-console source") {
		t.Errorf("google-oauth credential on http = %v, want refusal", err)
	}
	got, err := svc.AddSource(SourceSpec{Name: "search", Kind: "search-console", SiteURL: "sc-domain:example.com", Credentials: "gsc"})
	if err != nil {
		t.Fatalf("AddSource: %v", err)
	}
	if got.SearchType != "web" {
		t.Errorf("search_type = %q, want web (default)", got.SearchType)
	}
}

func TestBuildInputsSearchConsoleAbsolutisesFileSecret(t *testing.T) {
	t.Parallel()
	ws := t.TempDir()
	svc := New(ws)
	addGoogleCred(t, svc, "gsc", "file:.clavesa/credentials/gsc.secret")
	if _, err := svc.AddSource(SourceSpec{Name: "orders", Kind: "search-console", SiteURL: "sc-domain:example.com", SearchType: "image", StartFrom: "2026-01-01", Credentials: "gsc"}); err != nil {
		t.Fatal(err)
	}
	inputs, err := svc.buildInputs(context.Background(), mirrorTestGraph("orders"), "t", map[string]string{}, map[string]string{}, "cat")
	if err != nil {
		t.Fatalf("buildInputs: %v", err)
	}
	d, ok := inputs["x"].(map[string]any)
	if !ok {
		t.Fatalf("inputs[x] = %#v", inputs["x"])
	}
	for k, v := range map[string]any{"kind": "search_console", "site_url": "sc-domain:example.com", "search_type": "image", "start_from": "2026-01-01"} {
		if d[k] != v {
			t.Errorf("%s = %v, want %v", k, d[k], v)
		}
	}
	cred, _ := d["credentials"].(map[string]any)
	wantSecret := "file:" + filepath.Join(ws, ".clavesa", "credentials", "gsc.secret")
	if cred["kind"] != "google-oauth" || cred["secret"] != wantSecret || len(cred) != 2 {
		t.Errorf("credentials = %#v, want {kind: google-oauth, secret: %s}", cred, wantSecret)
	}
	if env := searchConsoleEnv(inputs); env != nil {
		t.Errorf("searchConsoleEnv without CLAVESA_GOOGLE_ENDPOINT = %v, want nil", env)
	}
	if hasARNCredential(inputs) {
		t.Error("hasARNCredential = true for a file: secret")
	}
}

func TestSyncOrchestrationSearchConsoleARN(t *testing.T) {
	t.Parallel()
	ws, dir := pipelineForAttachTest(t)
	svc := New(ws)
	addGoogleCred(t, svc, "gsc", gscARN)
	if _, err := svc.AddSource(SourceSpec{Name: "search", Kind: "search-console", SiteURL: "sc-domain:example.com", Credentials: "gsc"}); err != nil {
		t.Fatal(err)
	}
	if err := svc.AttachSource(dir, "search", "t1", "gsc"); err != nil {
		t.Fatalf("AttachSource: %v", err)
	}
	body, err := os.ReadFile(filepath.Join(ws, dir, "orchestration.tf"))
	if err != nil {
		t.Fatal(err)
	}
	got := string(body)
	want := `gsc = { kind = "search_console", site_url = "sc-domain:example.com", search_type = "web", start_from = "all", credentials = { kind = "google-oauth", secret = "` + gscARN + `" } }`
	if !strings.Contains(got, want) {
		t.Errorf("orchestration.tf missing descriptor\nwant: %s\ngot:\n%s", want, got)
	}
	if !strings.Contains(got, `Sid = "SourceSecrets"`) || !strings.Contains(got, `"`+gscARN+`",`) {
		t.Errorf("orchestration.tf missing the SourceSecrets grant on %s:\n%s", gscARN, got)
	}
}

// Two inputs whose position is kept per alias (search-console, s3 with
// partitions) under one alias share it, so attach, sync and run refuse
// them; attach leaves the pipeline as it was.
func TestPositionAliasesAreUnique(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct{ first, second string }{
		"two properties":        {"gsc1", "gsc2"},
		"two partitioned s3":    {"s3a", "s3b"},
		"one of each kind":      {"gsc1", "s3b"},
		"one of each, s3 first": {"s3a", "gsc2"},
		"one source read twice": {"s3a", "s3a"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			testPositionAliasClash(t, c.first, c.second)
		})
	}
}

func testPositionAliasClash(t *testing.T, one, two string) {
	ws, dir := pipelineForAttachTest(t)
	mainTF := filepath.Join(ws, dir, "main.tf")
	body, err := os.ReadFile(mainTF)
	if err != nil {
		t.Fatal(err)
	}
	second := "\nmodule \"t2\" {\n  source = \"github.com/vesahyp/clavesa//modules/transform/aws?ref=v0.18.0\"\n  name   = \"t2\"\n  sql    = \"SELECT 1\"\n}\n"
	if err := os.WriteFile(mainTF, append(body, second...), 0o644); err != nil {
		t.Fatal(err)
	}
	svc := New(ws)
	addGoogleCred(t, svc, "gsc", gscARN)
	for _, spec := range []SourceSpec{
		{Name: "gsc1", Kind: "search-console", SiteURL: "sc-domain:one.example", Credentials: "gsc"},
		{Name: "gsc2", Kind: "search-console", SiteURL: "sc-domain:two.example", Credentials: "gsc"},
		{Name: "s3a", Kind: "s3", Bucket: "b", Prefix: "a/", Format: "parquet", Partitions: []string{"year", "month"}},
		{Name: "s3b", Kind: "s3", Bucket: "b", Prefix: "b/", Format: "parquet", Partitions: []string{"day"}},
		{Name: "flat", Kind: "s3", Bucket: "b", Prefix: "c/", Format: "parquet"},
	} {
		if _, err := svc.AddSource(spec); err != nil {
			t.Fatal(err)
		}
	}
	if err := svc.AttachSource(dir, one, "t1", "gsc"); err != nil {
		t.Fatalf("first attach: %v", err)
	}
	before, _ := os.ReadFile(mainTF)
	for _, source := range []string{two, one} { // another source, and the same one again
		err := svc.AttachSource(dir, source, "t2", "gsc")
		if err == nil || !strings.Contains(err.Error(), `share the alias "gsc"`) || !strings.Contains(err.Error(), `"t2"`) {
			t.Errorf("attach %s to t2 as gsc = %v, want a refusal that names the alias and the transforms", source, err)
		}
	}
	if after, _ := os.ReadFile(mainTF); string(after) != string(before) {
		t.Errorf("a refused attach changed main.tf:\n%s", after)
	}

	// Written by hand: sync and run refuse it too.
	clash := strings.Replace(string(before), `name   = "t2"`, "name   = \"t2\"\n  inputs = { gsc = \"sources."+two+"\" }", 1)
	if clash == string(before) {
		t.Fatalf("main.tf has no t2 to edit:\n%s", before)
	}
	if err := os.WriteFile(mainTF, []byte(clash), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := svc.SyncOrchestration(dir, ""); err == nil || !strings.Contains(err.Error(), "share the alias") {
		t.Errorf("sync = %v, want a refusal", err)
	}
	if _, err := svc.prepareRun(dir); err == nil || !strings.Contains(err.Error(), "share the alias") {
		t.Errorf("run = %v, want a refusal", err)
	}

	// The way out that the message names: an attach alone keeps the old
	// input and is refused again, detach first and it works.
	err = svc.AttachSource(dir, two, "t2", "own")
	if err == nil || !strings.Contains(err.Error(), "source detach <pipeline> --to t2 --as gsc") {
		t.Errorf("attach beside the clash = %v, want a refusal that names the detach", err)
	}
	if err := svc.DetachInput(dir, "t2", "gsc"); err != nil {
		t.Errorf("detach: %v", err)
	}
	if err := svc.AttachSource(dir, two, "t2", "own"); err != nil {
		t.Errorf("attach after the detach: %v", err)
	}

	if err := os.WriteFile(mainTF, before, 0o644); err != nil {
		t.Fatal(err)
	}
	// A source without partitions keeps no position, so it may share a name.
	if err := svc.AttachSource(dir, "flat", "t2", "gsc"); err != nil {
		t.Errorf("an s3 source without partitions under the same alias: %v", err)
	}
	if err := svc.AttachSource(dir, two, "t2", "own"); err != nil {
		t.Errorf("an alias of its own: %v", err)
	}
}

// TestPreviewRegistrySourceSearchConsole: preview goes through the
// search-console fetch (the runner's module, 7 days) instead of refusing
// the credentialed source, and pages its rows.
func TestPreviewRegistrySourceSearchConsole(t *testing.T) {
	ws := t.TempDir()
	svc := New(ws)
	addGoogleCred(t, svc, "gsc", "file:.clavesa/credentials/gsc.secret")
	if _, err := svc.AddSource(SourceSpec{Name: "search", Kind: "search-console", SiteURL: "sc-domain:example.com", Credentials: "gsc"}); err != nil {
		t.Fatal(err)
	}
	var gotWS, gotSite string
	restore := preview.SetSearchConsoleFetcherForTest(func(_ context.Context, root string, spec sources.Spec, limit int) ([]map[string]interface{}, error) {
		gotWS, gotSite = root, spec.SiteURL
		return []map[string]interface{}{{"grain": "site", "clicks": 1}, {"grain": "page", "clicks": 2}, {"grain": "query", "clicks": 3}}, nil
	})
	defer restore()
	res, err := svc.PreviewRegistrySource(context.Background(), "search", 1, 1)
	if err != nil {
		t.Fatalf("PreviewRegistrySource: %v", err)
	}
	if gotWS != ws || gotSite != "sc-domain:example.com" {
		t.Errorf("fetch called with %q, %q", gotWS, gotSite)
	}
	if len(res.Items) != 1 || res.Items[0]["grain"] != "page" || len(res.Schema) != 11 {
		t.Errorf("preview = %+v", res)
	}
}

func TestSyncOrchestrationSearchConsoleFileSecret(t *testing.T) {
	t.Parallel()
	setup := func(t *testing.T) (*Service, string, string) {
		ws, dir := pipelineForAttachTest(t)
		svc := New(ws)
		addGoogleCred(t, svc, "gsc", "file:.clavesa/credentials/gsc.secret")
		if _, err := svc.AddSource(SourceSpec{Name: "search", Kind: "search-console", SiteURL: "sc-domain:example.com", Credentials: "gsc"}); err != nil {
			t.Fatal(err)
		}
		return svc, ws, dir
	}

	t.Run("local warehouse attaches", func(t *testing.T) {
		svc, _, dir := setup(t)
		if err := svc.AttachSource(dir, "search", "t1", "gsc"); err != nil {
			t.Fatalf("file: credential in a local-warehouse workspace = %v, want attach to work", err)
		}
		// The deploy path still refuses it: the Lambda cannot read a file on the Mac.
		err := svc.SyncOrchestrationForDeploy(dir)
		if err == nil || !strings.Contains(err.Error(), "local-only backend") {
			t.Errorf("deploy sync with file: credential = %v, want refusal", err)
		}
	})

	t.Run("cloud warehouse refuses at attach", func(t *testing.T) {
		svc, ws, dir := setup(t)
		if err := workspace.WriteWarehouse(ws, workspace.WarehouseCloud); err != nil {
			t.Fatal(err)
		}
		err := svc.AttachSource(dir, "search", "t1", "gsc")
		if err == nil || !strings.Contains(err.Error(), "local-only backend") {
			t.Errorf("file: credential in a cloud-warehouse workspace = %v, want emit-time refusal", err)
		}
	})
}
