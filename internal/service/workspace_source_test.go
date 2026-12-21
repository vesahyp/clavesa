package service

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/vesahyp/clavesa/internal/sources"
	"github.com/vesahyp/clavesa/internal/workspace"
)

const wsSourceCommit = `{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
{"metaData":{"id":"abc","format":{"provider":"parquet"},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":[],"configuration":{}}}
{"commitInfo":{"timestamp":1746615600000,"operation":"WRITE"}}
{"add":{"path":"part-00000.snappy.parquet","partitionValues":{},"size":42,"modificationTime":1746615600000,"dataChange":true}}
`

// A kind=workspace source (ADR-046 point 7): the consumer lists the
// producer's last write, the producer lists who reads its table, and the
// hosted copies carry both, since the hosted UI has no root to scan.
func TestWorkspaceSourceFreshnessAndReadBy(t *testing.T) {
	t.Setenv(workspace.WorkspacesRootEnv, "")
	base := t.TempDir()
	root := filepath.Join(base, "root")
	prod := filepath.Join(base, "prod")
	cons := filepath.Join(base, "cons")
	write := func(path, body string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(prod, "clavesa.json"), `{"name":"prod","cloud":"aws","version":1,"catalog":"clavesa_prod","system_catalog":"clavesa_prod_system","workspaces_root":"../root"}`)
	write(filepath.Join(prod, ".clavesa", "warehouse", "clavesa_prod", "traffic", "daily", "_delta_log", "00000000000000000000.json"), wsSourceCommit)
	write(filepath.Join(cons, "clavesa.json"), `{"name":"cons","cloud":"aws","version":1,"catalog":"clavesa_cons","system_catalog":"clavesa_cons_system","workspaces_root":"../root"}`)
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, d := range []string{prod, cons} {
		if err := os.Symlink(d, filepath.Join(root, filepath.Base(d))); err != nil {
			t.Fatal(err)
		}
	}
	if err := sources.New(cons).Add(sources.Spec{Name: "daily", Kind: sources.KindWorkspace, Workspace: "prod", Table: "traffic.daily"}); err != nil {
		t.Fatal(err)
	}

	list, err := New(cons).ListSources()
	if err != nil || len(list) != 1 {
		t.Fatalf("ListSources = %v / %v", list, err)
	}
	if list[0].ProducerUpdatedAt != "2025-05-07T11:00:00Z" {
		t.Errorf("producer_updated_at = %q, want the producer's last commit 2025-05-07T11:00:00Z", list[0].ProducerUpdatedAt)
	}
	// The stored spec stays as authored.
	if b, _ := os.ReadFile(sources.New(cons).Path("daily")); json.Valid(b) && strings.Contains(string(b), "producer_updated_at") {
		t.Errorf("the registry file holds producer_updated_at: %s", b)
	}

	rb, err := New(prod).ReadBy()
	if err != nil || len(rb["traffic.daily"]) != 1 || rb["traffic.daily"][0] != "cons" {
		t.Fatalf("ReadBy = %v / %v, want traffic.daily read by cons", rb, err)
	}
	if rb, _ := New(cons).ReadBy(); len(rb) != 0 {
		t.Errorf("the consumer's ReadBy = %v, want empty", rb)
	}

	// Hosted copies: the consumer's spec carries the producer's time, the
	// producer's tree carries who reads it.
	files, err := hostedTreeExtras(cons)
	if err != nil {
		t.Fatal(err)
	}
	var spec map[string]any
	for _, f := range files {
		if f.Key == ".clavesa/sources/daily.json" {
			_ = json.Unmarshal(f.Body, &spec)
		}
	}
	if spec["producer_updated_at"] != "2025-05-07T11:00:00Z" {
		t.Errorf("hosted source copy = %v, want producer_updated_at", spec)
	}
	files, err = hostedTreeExtras(prod)
	if err != nil {
		t.Fatal(err)
	}
	var tree string
	for _, f := range files {
		if f.Key == ReadByFile {
			tree = string(f.Body)
			write(filepath.Join(base, "hosted", ReadByFile), tree)
		}
	}
	if !strings.Contains(tree, `"cons"`) {
		t.Fatalf("hosted tree of the producer has no %s naming cons: %q", ReadByFile, tree)
	}
	// The published manifest has no workspaces_root (review of v2.35.0,
	// finding 4).
	all, err := HostedTreeFiles(prod, nil)
	if err != nil {
		t.Fatal(err)
	}
	var manifest string
	for _, f := range all {
		if f.Key == "clavesa.json" {
			manifest = string(f.Body)
		}
	}
	if !strings.Contains(manifest, `"name": "prod"`) || strings.Contains(manifest, "workspaces_root") {
		t.Errorf("published clavesa.json = %q, want the manifest without workspaces_root", manifest)
	}
	// The hosted copy answers from the file, and never scans a root, even
	// with a workspaces_root that reaches the other workspaces (../root
	// from base/hosted is the root above, where cons reads prod).
	write(filepath.Join(base, "hosted", "clavesa.json"), `{"name":"prod","cloud":"aws","version":1,"catalog":"clavesa_prod","system_catalog":"clavesa_prod_system","workspaces_root":"../root"}`)
	write(filepath.Join(base, "hosted", ReadByFile), `{"traffic.daily":["from-file"]}`)
	if rb, _ := New(filepath.Join(base, "hosted")).ReadBy(); len(rb["traffic.daily"]) != 1 || rb["traffic.daily"][0] != "from-file" {
		t.Errorf("hosted ReadBy = %v, want the file's answer only", rb)
	}
}

// A cloud read of another workspace's table grants that table's own S3
// location, never the producer's whole bucket (review of v2.35.0,
// finding 1).
func TestSyncOrchestrationWorkspaceSourceGrantsTablePrefixOnly(t *testing.T) {
	root := t.TempDir()
	prod := filepath.Join(root, "prod")
	if err := os.MkdirAll(prod, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(prod, "clavesa.json"), []byte(`{"name":"prod","cloud":"aws","version":1,"catalog":"clavesa_prod","system_catalog":"clavesa_prod_system"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv(workspace.WorkspacesRootEnv, root)
	ws, dir := pipelineForAttachTest(t)
	svc := New(ws)
	if _, err := svc.AddSource(SourceSpec{Name: "daily", Kind: sources.KindWorkspace, Workspace: "prod", Table: "traffic.daily"}); err != nil {
		t.Fatal(err)
	}
	if err := svc.AttachSource(dir, "daily", "t1", "raw"); err != nil {
		t.Fatal(err)
	}
	if err := svc.SyncOrchestration(dir, ""); err != nil {
		t.Fatalf("SyncOrchestration: %v", err)
	}
	b, err := os.ReadFile(filepath.Join(ws, dir, "orchestration.tf"))
	if err != nil {
		t.Fatal(err)
	}
	got := string(b)
	for _, want := range []string{
		`raw = { kind = "glue_table", table = "clavesa_prod__traffic.daily" }`,
		`data "aws_glue_catalog_table" "clavesa_foreign_0"`,
		`"arn:aws:s3:::prod-clavesa/${local.clavesa_foreign_0_prefix}/*"`,
		`"s3:prefix" = [local.clavesa_foreign_0_prefix, "${local.clavesa_foreign_0_prefix}/*"]`,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("orchestration.tf missing %s", want)
		}
	}
	if strings.Contains(got, `"arn:aws:s3:::prod-clavesa/*"`) {
		t.Error("orchestration.tf grants the producer's whole bucket")
	}
}
