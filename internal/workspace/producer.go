package workspace

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// WorkspacesRootEnv names the directory of workspaces a kind=workspace
// source finds its producer in (ADR-046 point 7). It wins over the
// manifest's workspaces_root.
const WorkspacesRootEnv = "CLAVESA_WORKSPACES_ROOT"

// WorkspacesRoot is the directory of workspaces the workspace at root
// reads other workspaces' tables from: $CLAVESA_WORKSPACES_ROOT, else
// workspaces_root in clavesa.json (relative to the workspace), else "".
func WorkspacesRoot(root string) string {
	if v := os.Getenv(WorkspacesRootEnv); v != "" {
		return v
	}
	m, err := Load(root)
	if err != nil || m == nil || m.WorkspacesRoot == "" {
		return ""
	}
	if filepath.IsAbs(m.WorkspacesRoot) {
		return m.WorkspacesRoot
	}
	return filepath.Join(root, m.WorkspacesRoot)
}

// Producer is a workspace found in a workspaces root.
type Producer struct {
	// Path is the workspace's real directory (symlinks resolved).
	Path     string
	Manifest *Manifest
}

// RootWorkspaces lists the other workspaces in the workspaces root of
// the workspace at root: directories, or links to them, with a
// clavesa.json. A manifest without a name takes the directory's name.
func RootWorkspaces(root string) []Producer {
	dir := WorkspacesRoot(root)
	if dir == "" {
		return nil
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	self, _ := filepath.EvalSymlinks(root)
	var out []Producer
	for _, e := range entries {
		p := filepath.Join(dir, e.Name())
		st, err := os.Stat(p)
		if err != nil || !st.IsDir() {
			continue
		}
		real, err := filepath.EvalSymlinks(p)
		if err != nil || real == self {
			continue
		}
		m, err := Load(real)
		if err != nil || m == nil {
			continue
		}
		if m.Name == "" {
			m.Name = e.Name()
		}
		out = append(out, Producer{Path: real, Manifest: m})
	}
	return out
}

// FindProducer finds the workspace named name in the workspaces root of
// the workspace at root: a directory, or a symlink to one, whose
// clavesa.json names it. The name in clavesa.json decides; the directory
// name is the fallback for a manifest without one.
func FindProducer(root, name string) (*Producer, error) {
	dir := WorkspacesRoot(root)
	if dir == "" {
		return nil, fmt.Errorf("workspace %q: no workspaces root: set workspaces_root in clavesa.json or $%s to a directory of workspaces (or links to them)", name, WorkspacesRootEnv)
	}
	if _, err := os.Stat(dir); err != nil {
		return nil, fmt.Errorf("workspace %q: read workspaces root: %w", name, err)
	}
	var seen []string
	for _, p := range RootWorkspaces(root) {
		seen = append(seen, p.Manifest.Name)
		if p.Manifest.Name == name {
			return &p, nil
		}
	}
	sort.Strings(seen)
	return nil, fmt.Errorf("workspace %q is not in the workspaces root %s (found: %s)", name, dir, strings.Join(seen, ", "))
}

// LocalTableDir is the folder of a producer's local-warehouse table
// `<schema>.<table>`: <warehouse>/<catalog>/<schema>/<table>.
func (p *Producer) LocalTableDir(table string) string {
	schema, tbl, _ := strings.Cut(table, ".")
	return filepath.Join(LocalWarehouseDir(p.Path), p.Manifest.CatalogIdentifier(), schema, tbl)
}

// GlueTable is the producer's table `<schema>.<table>` in the Glue
// catalog of a cloud warehouse: database <catalog>__<schema>.
func (p *Producer) GlueTable(table string) string {
	schema, tbl, _ := strings.Cut(table, ".")
	return p.Manifest.CatalogIdentifier() + "__" + schema + "." + tbl
}

// Bucket is the producer's workspace bucket in a cloud warehouse, where
// its tables live (modules/workspace: <workspace name>-clavesa).
func (p *Producer) Bucket() string {
	return p.Manifest.Name + "-clavesa"
}
