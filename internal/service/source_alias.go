package service

import (
	"fmt"

	"github.com/vesahyp/clavesa/internal/graph"
	"github.com/vesahyp/clavesa/internal/sources"
)

// keepsPositionByAlias reports whether the runner keeps how far an input
// from this source has been read per pipeline and alias (_watermark_uri):
// the last imported day of a search-console source, the last partition of
// an s3 source with partitions.
func keepsPositionByAlias(spec sources.Spec) bool {
	return spec.Kind == sources.KindSearchConsole || (spec.Kind == "s3" && len(spec.Partitions) > 0)
}

// validatePositionAliases refuses a pipeline whose enabled transforms read
// two such inputs under one alias, of one kind or of both. They would share
// one position, so the second input would start where the first one stands
// and skip what it has not read. That holds for one source read by two
// transforms as well: the first transform moves the position before the
// second one reads it.
func (s *Service) validatePositionAliases(g *graph.PipelineGraph) error {
	store := sources.New(s.workspace)
	type use struct{ node, kind, source string }
	byAlias := map[string]use{}
	for _, n := range g.Nodes {
		if n.Type != "transform" || !nodeEnabled(n) {
			continue
		}
		srcInputs, _ := n.Config["source_inputs"].(map[string]interface{})
		for _, alias := range sortedKeys(srcInputs) {
			name := sourceInputName(srcInputs[alias])
			if name == "" {
				continue
			}
			spec, err := store.Get(name)
			if err != nil || !keepsPositionByAlias(spec) {
				continue
			}
			first, taken := byAlias[alias]
			if !taken {
				byAlias[alias] = use{node: n.ID, kind: spec.Kind, source: name}
				continue
			}
			// In the cloud an s3 source has one queue, and a file taken from it
			// by one transform never reaches another, whatever the aliases.
			advice := fmt.Sprintf("then attach it under another one (clavesa source attach <pipeline> %s --to %s --as <new alias>) and use that name in the transform's code", name, n.ID)
			if first.source == name && spec.Kind == "s3" {
				advice = fmt.Sprintf("then let %[2]s read the output of %[1]s (clavesa node connect <pipeline> --from %[1]s --to %[2]s --input %[3]s): "+
					"in the cloud each new file reaches only one transform, also under two aliases. In local runs a second alias is enough", first.node, n.ID, alias)
			}
			return fmt.Errorf("two inputs share the alias %[1]q: %[2]s source %[3]q in transform %[4]q and %[5]s source %[6]q in transform %[7]q; "+
				"how far an input has been read is kept per alias, so one of them would skip data. "+
				"If %[7]s has the input already, detach it first (clavesa source detach <pipeline> --to %[7]s --as %[1]s), %[8]s",
				alias, first.kind, first.source, first.node, spec.Kind, name, n.ID, advice)
		}
	}
	return nil
}
