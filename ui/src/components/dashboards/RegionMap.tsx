/**
 * RegionMap — choropleth over the workspace's own shapes (ADR-045).
 *
 * The widget names a map, `.clavesa/maps/<map>.geojson` in the workspace
 * (GET /dashboards/maps/<map>), and the feature property (`region_key`,
 * default "name") whose value matches the dataset's `region_field`.
 * Clavesa ships no regions of its own for it: any GeoJSON of any area
 * works. A region is filled in the accent at a strength that follows the
 * square root of its value; one with no data takes the muted land colour. A tap (or hover)
 * names the region and its value under the map, so it works on a phone.
 * The data's regions that the map lacks are listed, so a wrong
 * region_key or a spelling does not fail silently.
 */

import { useMemo, useState } from "react";
import { geoArea, geoMercator, geoPath } from "d3-geo";
import type { ExtendedFeatureCollection, GeoPermissibleObjects } from "d3-geo";

import { useDashboardMap, type DashboardQueryResult } from "@/lib/queries";
import { cn } from "@/lib/utils";

import { regionKey, regionValues, unmatchedRegions } from "./chartLogic";
import { SERIES_PALETTE } from "./chartKit";

/**
 * d3-geo reads a polygon's outer ring clockwise; RFC 7946 GeoJSON winds
 * it counterclockwise, which d3 takes as the whole sphere minus the shape
 * (the map turns into one filled square). A polygon whose area is more
 * than half the sphere is the inverted one: its rings are reversed.
 */
type Ring = number[][];
function rewindPolygon(rings: Ring[]): Ring[] {
  const area = geoArea({ type: "Polygon", coordinates: rings } as unknown as Parameters<typeof geoArea>[0]);
  return area > 2 * Math.PI ? rings.map((r) => [...r].reverse()) : rings;
}
function rewindForD3<T extends { geometry?: unknown }>(feature: T): T {
  const g = feature.geometry as { type?: string; coordinates?: unknown } | null;
  if (!g || !g.coordinates) return feature;
  if (g.type === "Polygon") {
    return { ...feature, geometry: { ...g, coordinates: rewindPolygon(g.coordinates as Ring[]) } };
  }
  if (g.type === "MultiPolygon") {
    return { ...feature, geometry: { ...g, coordinates: (g.coordinates as Ring[][]).map(rewindPolygon) } };
  }
  return feature;
}

const W = 400;
const H = 400;

interface RegionMapProps {
  data: DashboardQueryResult;
  map: string;
  regionKeyProp: string;
  regionField: string;
  valueField: string;
  tooltipField?: string;
  apiBase?: string;
  format: (v: unknown) => string;
}

export function RegionMap({
  data,
  map,
  regionKeyProp,
  regionField,
  valueField,
  tooltipField,
  apiBase,
  format,
}: RegionMapProps) {
  const shapes = useDashboardMap(map, apiBase);
  const [picked, setPicked] = useState<number | null>(null);
  const prop = regionKeyProp || "name";

  const rIdx = data.columns.findIndex((c) => c.name === regionField);
  const vIdx = data.columns.findIndex((c) => c.name === valueField);
  const tIdx = tooltipField ? data.columns.findIndex((c) => c.name === tooltipField) : -1;

  const drawn = useMemo(() => {
    if (!shapes.data || rIdx < 0 || vIdx < 0) return null;
    const fc = { ...shapes.data, features: shapes.data.features.map((f) => rewindForD3(f)) };
    const values = regionValues(data.rows, rIdx, vIdx);
    const tips = new Map<string, string>();
    if (tIdx >= 0) for (const r of data.rows) tips.set(regionKey(r[rIdx]), String(r[tIdx] ?? ""));
    const projection = geoMercator().fitExtent(
      [
        [4, 4],
        [W - 4, H - 4],
      ],
      fc as unknown as ExtendedFeatureCollection,
    );
    const path = geoPath(projection);
    let max = 0;
    for (const v of values.values()) if (v > max) max = v;
    const names = fc.features.map((f) => String(f.properties?.[prop] ?? ""));
    const regions = fc.features.map((f, i) => {
      const k = regionKey(names[i]);
      return {
        name: names[i],
        d: path(f as unknown as GeoPermissibleObjects) ?? "",
        value: values.get(k),
        tip: tips.get(k),
      };
    });
    return { regions, max, unmatched: unmatchedRegions(values, names) };
  }, [shapes.data, data.rows, rIdx, vIdx, tIdx, prop]);

  if (shapes.error) {
    return (
      <p className="flex flex-1 items-center justify-center p-4 text-center text-xs text-muted-foreground">
        No map {map}: the workspace keeps it in .clavesa/maps/{map}.geojson
      </p>
    );
  }
  if (rIdx < 0 || vIdx < 0) {
    return (
      <p className="flex flex-1 items-center justify-center p-4 text-xs text-muted-foreground">
        Widget needs `region_field` and `value_field` to render
      </p>
    );
  }
  if (!drawn) return <div className="flex-1 animate-pulse rounded bg-muted/40" />;

  const color = SERIES_PALETTE[0];
  const sel = picked !== null ? drawn.regions[picked] : null;
  const caption = sel
    ? `${sel.name}: ${sel.value === undefined ? "no data" : (sel.tip || format(sel.value))}`
    : `Highest ${format(drawn.max)}. Tap a region.`;
  return (
    <div className="flex min-h-0 flex-1 flex-col gap-1 px-2 pb-3 text-xs text-muted-foreground" data-testid="region-map">
      <svg
        viewBox={`0 0 ${W} ${H}`}
        preserveAspectRatio="xMidYMid meet"
        className="min-h-0 w-full flex-1"
        role="img"
        aria-label={`${valueField} by ${regionField}`}
        onMouseLeave={() => setPicked(null)}
      >
        {drawn.regions.map((r, i) => {
          // Square root: counts by region are skewed (one capital region),
          // and a linear fill would draw every other region alike.
          const share = r.value === undefined || drawn.max <= 0 ? null : Math.sqrt(Math.max(0, r.value) / drawn.max);
          return (
            <path
              key={i}
              d={r.d}
              data-testid="region-map-region"
              className={cn("cursor-pointer stroke-border outline-none", picked === i && "stroke-foreground")}
              strokeWidth={picked === i ? 1.6 : 0.6}
              style={{
                fill:
                  share === null
                    ? "var(--muted)"
                    : `color-mix(in srgb, ${color} ${Math.round(25 + 75 * share)}%, transparent)`,
              }}
              onClick={() => setPicked(picked === i ? null : i)}
              onMouseEnter={() => setPicked(i)}
            >
              <title>{`${r.name}: ${r.value === undefined ? "no data" : (r.tip || format(r.value))}`}</title>
            </path>
          );
        })}
      </svg>
      <p className="px-2 tabular-nums" data-testid="region-map-caption">
        {caption}
      </p>
      {drawn.unmatched.length > 0 && (
        <p className="px-2 text-[11px]" data-testid="region-map-unmatched">
          Not on the map ({prop}): {drawn.unmatched.slice(0, 5).join(", ")}
          {drawn.unmatched.length > 5 ? ` and ${drawn.unmatched.length - 5} more` : ""}
        </p>
      )}
    </div>
  );
}
