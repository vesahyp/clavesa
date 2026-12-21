package service

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

// DashboardMapsDir is where a workspace keeps the shapes of its
// region_map widgets: one GeoJSON FeatureCollection per file,
// .clavesa/maps/<name>.geojson. Clavesa ships no shapes of its own for
// them: the workspace brings the regions its data names (ADR-045).
const DashboardMapsDir = ".clavesa/maps"

// maxDashboardMapBytes caps one map file. The map is sent whole to every
// viewer of the widget and published in the hosted summary, so a
// simplified shape belongs here, not survey-grade geometry.
const maxDashboardMapBytes = 4 << 20

// DashboardMap returns the GeoJSON of map name. A name outside the
// dataset-name alphabet, or no such file, is os.ErrNotExist.
func (s *Service) DashboardMap(_ context.Context, name string) ([]byte, error) {
	if !validDatasetName(name) {
		return nil, os.ErrNotExist
	}
	path := filepath.Join(s.workspace, filepath.FromSlash(DashboardMapsDir), name+".geojson")
	fi, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		return nil, os.ErrNotExist
	}
	if fi.Size() > maxDashboardMapBytes {
		return nil, fmt.Errorf("map %q is %d bytes, more than the %d a map may have: simplify its shapes", name, fi.Size(), maxDashboardMapBytes)
	}
	body, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var fc struct {
		Type     string            `json:"type"`
		Features []json.RawMessage `json:"features"`
	}
	if err := json.Unmarshal(body, &fc); err != nil || fc.Type != "FeatureCollection" {
		return nil, fmt.Errorf("map %q is not a GeoJSON FeatureCollection", name)
	}
	return body, nil
}
