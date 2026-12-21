package service

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDashboardMap(t *testing.T) {
	ws := t.TempDir()
	dir := filepath.Join(ws, ".clavesa", "maps")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	fc := `{"type":"FeatureCollection","features":[{"type":"Feature","properties":{"name":"A"},"geometry":null}]}`
	for name, body := range map[string]string{"regions": fc, "broken": `{"type":"Feature"}`, "notjson": "x"} {
		if err := os.WriteFile(filepath.Join(dir, name+".geojson"), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	svc := New(ws)
	ctx := context.Background()
	got, err := svc.DashboardMap(ctx, "regions")
	if err != nil || string(got) != fc {
		t.Fatalf("regions = %q, %v", got, err)
	}
	for _, name := range []string{"missing", "../maps/regions", "Regions", ""} {
		if _, err := svc.DashboardMap(ctx, name); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("map %q: err = %v, want not exist", name, err)
		}
	}
	for _, name := range []string{"broken", "notjson"} {
		if _, err := svc.DashboardMap(ctx, name); err == nil || !strings.Contains(err.Error(), "FeatureCollection") {
			t.Errorf("map %q: err = %v, want not a FeatureCollection", name, err)
		}
	}
	big := make([]byte, maxDashboardMapBytes+1)
	if err := os.WriteFile(filepath.Join(dir, "big.geojson"), big, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.DashboardMap(ctx, "big"); err == nil || !strings.Contains(err.Error(), "simplify") {
		t.Errorf("big map: err = %v, want the size limit", err)
	}
}
