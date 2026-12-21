//go:build integration

package integration

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestWorkspaceSourceEndToEnd: one workspace reads another's output table
// through a kind=workspace source (ADR-046 point 7). Two workspaces sit in
// one root; the producer runs a pipeline, the consumer registers the
// producer's table and runs a pipeline over it. Touches source register
// --workspace-name, the local read (a read-only Delta path mount), the
// consumer's lineage and Inputs, and the producer's read-by.
func TestWorkspaceSourceEndToEnd(t *testing.T) {
	base := newWorkspace(t)
	root := filepath.Join(base, "root")
	prod := filepath.Join(base, "prod")
	cons := filepath.Join(base, "cons")
	for _, d := range []string{root, prod, cons} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	testWorkspacesMu.Lock()
	testWorkspaces = append(testWorkspaces, prod, cons)
	testWorkspacesMu.Unlock()

	// The producer: a CSV source and one SQL step, written to its warehouse.
	run(t, "workspace", "init", "prod-ws", "--workspace", prod)
	run(t, "pipeline", "create", "orders", "--workspace", prod)
	srv, _ := addRegistrySourceFromTestdata(t, prod, "orders", "orders.csv", "csv")
	defer srv.Close()
	agg := addNode(t, prod, "orders", "transform")
	run(t, "node", "edit", "orders", agg, "--set", "sql=SELECT status, SUM(amount) AS total FROM orders GROUP BY status", "--workspace", prod)
	run(t, "source", "attach", "orders", "orders", "--to", agg, "--as", "orders", "--workspace", prod)
	run(t, "pipeline", "run", "orders", "--workspace", prod, "--json")

	// The consumer finds it through the root (links, as in practice).
	run(t, "workspace", "init", "cons-ws", "--workspace", cons)
	for _, d := range []string{prod, cons} {
		if err := os.Symlink(d, filepath.Join(root, filepath.Base(d))); err != nil {
			t.Fatal(err)
		}
	}
	for _, d := range []string{prod, cons} {
		setManifestField(t, d, "workspaces_root", "../root")
	}
	table := "orders." + agg
	run(t, "source", "register", "totals", "--workspace-name", "prod-ws", "--table", table, "--workspace", cons)
	run(t, "pipeline", "create", "report", "--workspace", cons)
	top := addNode(t, cons, "report", "transform")
	run(t, "node", "edit", "report", top, "--set", "sql=SELECT COUNT(*) AS statuses, SUM(total) AS total FROM totals", "--workspace", cons)
	run(t, "source", "attach", "report", "totals", "--to", top, "--as", "totals", "--workspace", cons)
	out := run(t, "pipeline", "run", "report", "--workspace", cons, "--json")
	var res struct {
		Nodes []struct {
			Status string `json:"status"`
			Note   string `json:"note"`
		} `json:"nodes"`
	}
	if err := json.Unmarshal([]byte(out), &res); err != nil || len(res.Nodes) != 1 || res.Nodes[0].Status != "ok" {
		t.Fatalf("consumer run = %s (err %v), want one ok node", out, err)
	}

	// The consumer's rows are the producer's: orders.csv has statuses.
	q := run(t, "query", "--workspace", cons, "--json", "SELECT statuses FROM clavesa_cons_ws__report."+top)
	var qr struct {
		Rows [][]any `json:"rows"`
	}
	if err := json.Unmarshal([]byte(q), &qr); err != nil || len(qr.Rows) != 1 {
		t.Fatalf("consumer query = %s (err %v)", q, err)
	}
	if n, _ := qr.Rows[0][0].(string); n == "" || n == "0" {
		if f, ok := qr.Rows[0][0].(float64); !ok || f == 0 {
			t.Errorf("statuses = %v, want the producer's status count", qr.Rows[0][0])
		}
	}

	// Inputs names the producer and its table.
	list := run(t, "source", "list", "--workspace", cons)
	if !strings.Contains(list, "prod-ws:"+table) {
		t.Errorf("source list = %q, want prod-ws:%s", list, table)
	}
}

// setManifestField sets one top-level key of a workspace's clavesa.json.
func setManifestField(t *testing.T, ws, key, value string) {
	t.Helper()
	path := filepath.Join(ws, "clavesa.json")
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	m[key] = value
	out, _ := json.MarshalIndent(m, "", "  ")
	if err := os.WriteFile(path, append(out, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
}
