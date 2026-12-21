/**
 * chartLogic — the dashboard charts' rules that need no React, so
 * `make ui-chart-logic-check` (ui/scripts/chart-logic-check.mjs) can test
 * them in node.
 */

// ---------------------------------------------------------------------------
// Series on and off
// ---------------------------------------------------------------------------

/**
 * The hidden series that still count: those among `keys`. When they would
 * be every key (a filter change left only series the viewer had hidden),
 * none count, so a chart never goes blank.
 */
export function liveHidden(hidden: ReadonlySet<string>, keys: readonly string[]): Set<string> {
  const ks = new Set(keys);
  const live = new Set([...hidden].filter((k) => ks.has(k)));
  if (ks.size > 0 && live.size >= ks.size) return new Set();
  return live;
}

/**
 * The hidden set after a tap on `key`: shown again if it was hidden,
 * hidden if at least one other series stays on, else unchanged.
 */
export function toggleHidden(
  hidden: ReadonlySet<string>,
  keys: readonly string[],
  key: string,
): Set<string> {
  const live = liveHidden(hidden, keys);
  if (live.has(key)) {
    live.delete(key);
    return live;
  }
  const on = keys.filter((k) => !live.has(k)).length;
  if (on <= 1) return live;
  live.add(key);
  return live;
}

// ---------------------------------------------------------------------------
// x values: timestamps
// ---------------------------------------------------------------------------

// A timestamp ("2026-11-19 10:25:11.727 UTC", or ISO with a T) is too wide
// for an axis tick. Its tick reads "19.11 12:25" (day.month, as elsewhere
// in the UI), its hover heading "19.11.2026 12:25:11"; both in the
// viewer's time zone when the value says it is UTC. When every value is
// at midnight (one row per day), the time is left out: "19.11" and
// "19.11.2026". Dates and other values pass unchanged.
const TIMESTAMP = /^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2})(?::(\d{2}))?/;
const UTC_SUFFIX = /(\s?UTC|Z|[+-]00:?00)$/i;
const MIDNIGHT = /^\d{4}-\d{2}-\d{2}[ T]00:00(:00(\.0+)?)?(\s?UTC|Z|[+-]00:?00)?$/i;

interface Parts {
  y: number;
  mo: number;
  d: number;
  h: string;
  mi: string;
  s: string;
}

function parts(v: unknown): Parts | null {
  const str = String(v ?? "").trim();
  const m = TIMESTAMP.exec(str);
  if (!m) return null;
  const sec = m[6] ?? "00";
  if (UTC_SUFFIX.test(str)) {
    const dt = new Date(`${m[1]}-${m[2]}-${m[3]}T${m[4]}:${m[5]}:${sec}Z`);
    if (!Number.isNaN(dt.getTime())) {
      const p2 = (n: number) => String(n).padStart(2, "0");
      return {
        y: dt.getFullYear(),
        mo: dt.getMonth() + 1,
        d: dt.getDate(),
        h: p2(dt.getHours()),
        mi: p2(dt.getMinutes()),
        s: p2(dt.getSeconds()),
      };
    }
  }
  return { y: Number(m[1]), mo: Number(m[2]), d: Number(m[3]), h: m[4], mi: m[5], s: sec };
}

/** True when there are values and every one is a timestamp at midnight. */
export function allMidnight(values: readonly unknown[]): boolean {
  return values.length > 0 && values.every((v) => MIDNIGHT.test(String(v ?? "").trim()));
}

export interface XFormat {
  /** The axis tick: "19.11 12:25", or "19.11" for daily values. */
  tick: (v: unknown) => string;
  /** The hover card's heading: "19.11.2026 12:25:11", or "19.11.2026". */
  heading: (v: unknown) => string;
}

/** How a chart writes its x values, from all of them. */
export function xFormat(values: readonly unknown[]): XFormat {
  // A daily midnight is a date: no time, and no shift into the viewer's
  // zone (00:00 UTC is the day itself, not 02:00 of it).
  if (allMidnight(values)) {
    const day = (v: unknown) => {
      const m = TIMESTAMP.exec(String(v ?? "").trim());
      return m ? { y: Number(m[1]), mo: Number(m[2]), d: Number(m[3]) } : null;
    };
    return {
      tick: (v) => {
        const p = day(v);
        return p ? `${p.d}.${p.mo}` : String(v ?? "");
      },
      heading: (v) => {
        const p = day(v);
        return p ? `${p.d}.${p.mo}.${p.y}` : String(v ?? "");
      },
    };
  }
  return {
    tick: (v) => {
      const p = parts(v);
      return p ? `${p.d}.${p.mo} ${p.h}:${p.mi}` : String(v ?? "");
    },
    heading: (v) => {
      const p = parts(v);
      return p ? `${p.d}.${p.mo}.${p.y} ${p.h}:${p.mi}:${p.s}` : String(v ?? "");
    },
  };
}

// ---------------------------------------------------------------------------
// Pie slices
// ---------------------------------------------------------------------------

export interface Slice {
  /** The slice's name, also its key: the hidden set holds names. */
  key: string;
  name: string;
  value: number;
  /** Index into the series palette, or -1 for "Other". */
  slot: number;
}

/**
 * The slices of a pie: rows with the same name summed, positive values
 * only, the biggest first, the tail past `max` folded into "Other". A
 * slice's colour slot comes from the alphabetical order of the names
 * shown, so a change in the values' order never swaps two colours.
 */
export function pieSlices(
  rows: ReadonlyArray<{ name: string; value: number }>,
  max: number,
): Slice[] {
  const sums = new Map<string, number>();
  for (const r of rows) {
    if (!Number.isFinite(r.value) || r.value <= 0) continue;
    sums.set(r.name, (sums.get(r.name) ?? 0) + r.value);
  }
  const all = [...sums].map(([name, value]) => ({ name, value })).sort((a, b) => b.value - a.value);
  const top = all.length > max ? all.slice(0, max) : all;
  const order = [...top.map((s) => s.name)].sort((a, b) => a.localeCompare(b));
  const slices: Slice[] = top.map((s) => ({
    key: s.name,
    name: s.name,
    value: s.value,
    slot: order.indexOf(s.name),
  }));
  if (all.length > max) {
    const rest = all.slice(max).reduce((n, s) => n + s.value, 0);
    // The tail's own key cannot clash with a real "Other" category.
    slices.push({ key: "\u0000other", name: "Other", value: rest, slot: -1 });
  }
  return slices;
}

// ---------------------------------------------------------------------------
// Table values
// ---------------------------------------------------------------------------

/**
 * True when a cell value looks like an identifier (a run ID, a hash, a
 * UUID): one token of 8 or more letters, digits and - _ . :, with at
 * least one letter and one digit, and not a date. Judged from the value
 * only, never from the column's name. Such values are set in a monospace
 * font so their characters line up.
 */
export function isIdLike(v: unknown): boolean {
  const s = String(v ?? "").trim();
  if (s.length < 8 || !/^[A-Za-z0-9][A-Za-z0-9_.:-]*$/.test(s)) return false;
  if (/^\d{4}-\d{2}-\d{2}/.test(s)) return false;
  return /[A-Za-z]/.test(s) && /\d/.test(s);
}

// ---------------------------------------------------------------------------
// sparkline tile
// ---------------------------------------------------------------------------

/**
 * The number of a sparkline tile: the sum of the numeric values (the
 * default), or the last of them for "last". Cells that are not numbers
 * are left out; with none left, null.
 */
export function sparkValue(values: readonly unknown[], aggregate: string | undefined): number | null {
  const nums = values
    .filter((v) => v !== null && v !== undefined && v !== "")
    .map(Number)
    .filter((n) => Number.isFinite(n));
  if (nums.length === 0) return null;
  if (aggregate === "last") return nums[nums.length - 1];
  return nums.reduce((a, b) => a + b, 0);
}

/**
 * The base a sparkline's change is measured against: the compare column
 * aggregated like the value, but only when the rows it reads all have
 * one (every row for sum, the last row for last). A comparison over part
 * of the rows (a history shorter than the window) is not shown.
 */
export function sparkBase(compare: readonly unknown[], aggregate: string | undefined): number | null {
  const has = (v: unknown) => v !== null && v !== undefined && v !== "" && Number.isFinite(Number(v));
  if (compare.length === 0) return null;
  if (aggregate === "last") return has(compare[compare.length - 1]) ? Number(compare[compare.length - 1]) : null;
  if (!compare.every(has)) return null;
  return sparkValue(compare, "sum");
}

/**
 * The change from `base` to `value` as a fraction (0.25 is +25 %). Null
 * when it has no meaning: a missing side, or a base of 0.
 */
export function sparkChange(value: number | null, base: number | null): number | null {
  if (value === null || base === null || base === 0) return null;
  return value / base - 1;
}

// ---------------------------------------------------------------------------
// heatmap
// ---------------------------------------------------------------------------

export interface HeatGrid {
  /** Column labels, left to right. */
  xs: string[];
  /** Row labels, top to bottom. */
  ys: string[];
  /** cells[row][col]: the summed value, or null where no row of the result has one. */
  cells: (number | null)[][];
  max: number;
}

const INT = /^-?\d+$/;

/**
 * The categories of one heatmap axis. In the order the rows bring them,
 * or, when every one is a whole number, every whole number from the
 * smallest to the largest (so an hour with no rows still has a column),
 * when that range is at most `maxFill` long.
 */
export function heatAxis(values: readonly unknown[], maxFill = 100): string[] {
  const seen: string[] = [];
  const has = new Set<string>();
  for (const v of values) {
    const k = String(v ?? "");
    if (!has.has(k)) {
      has.add(k);
      seen.push(k);
    }
  }
  if (seen.length > 0 && seen.every((k) => INT.test(k))) {
    const ns = seen.map(Number);
    const lo = Math.min(...ns);
    const hi = Math.max(...ns);
    if (hi - lo < maxFill) return Array.from({ length: hi - lo + 1 }, (_, i) => String(lo + i));
  }
  return seen;
}

/** The heatmap of rows: x and y name the cell, v is summed into it. */
export function heatGrid(
  rows: readonly (readonly unknown[])[],
  xIdx: number,
  yIdx: number,
  vIdx: number,
): HeatGrid {
  const xs = heatAxis(rows.map((r) => r[xIdx]));
  const ys = heatAxis(rows.map((r) => r[yIdx]));
  const xi = new Map(xs.map((x, i) => [x, i]));
  const yi = new Map(ys.map((y, i) => [y, i]));
  const cells: (number | null)[][] = ys.map(() => xs.map(() => null));
  let max = 0;
  for (const r of rows) {
    const raw = r[vIdx];
    const n = Number(raw);
    if (raw === null || raw === undefined || raw === "" || !Number.isFinite(n)) continue;
    const c = xi.get(String(r[xIdx] ?? ""));
    const w = yi.get(String(r[yIdx] ?? ""));
    if (c === undefined || w === undefined) continue;
    const sum = (cells[w][c] ?? 0) + n;
    cells[w][c] = sum;
    if (sum > max) max = sum;
  }
  return { xs, ys, cells, max };
}

/** Which of n axis labels to print so about `room` of them show. */
export function labelEvery(n: number, room: number): number {
  return n <= room ? 1 : Math.ceil(n / room);
}

// ---------------------------------------------------------------------------
// funnel
// ---------------------------------------------------------------------------

export interface FunnelStep {
  label: string;
  value: number;
  /** value / the first step's value; null when the first step is 0. */
  ofFirst: number | null;
  /** value / the step before's value; null on the first step or after a 0. */
  ofPrev: number | null;
}

export interface Funnel {
  /** The group's name (the x_field value) in the per-row form, else "". */
  name: string;
  steps: FunnelStep[];
}

function num(v: unknown): number {
  const n = Number(v);
  return v === null || v === undefined || v === "" || !Number.isFinite(n) ? 0 : n;
}

function stepsOf(pairs: [string, number][]): FunnelStep[] {
  const first = pairs[0]?.[1] ?? 0;
  return pairs.map(([label, value], i) => ({
    label,
    value,
    ofFirst: first > 0 ? value / first : null,
    ofPrev: i > 0 && pairs[i - 1][1] > 0 ? value / pairs[i - 1][1] : null,
  }));
}

/**
 * The funnels of a result. Without step columns: one funnel, a step per
 * row in row order (label from xIdx, value from vIdx). With two or more
 * step columns: a funnel per row, named by xIdx, its steps the columns
 * in the order given, labelled by their names.
 */
export function funnels(
  rows: readonly (readonly unknown[])[],
  xIdx: number,
  vIdx: number,
  stepCols: readonly { idx: number; name: string }[] = [],
): Funnel[] {
  if (stepCols.length >= 2) {
    return rows.map((r) => ({
      name: String(r[xIdx] ?? ""),
      steps: stepsOf(stepCols.map((c) => [c.name, num(r[c.idx])])),
    }));
  }
  return [{ name: "", steps: stepsOf(rows.map((r) => [String(r[xIdx] ?? ""), num(r[vIdx])])) }];
}

// ---------------------------------------------------------------------------
// region map
// ---------------------------------------------------------------------------

/** How a region name is compared: trimmed, case and accents kept apart from spacing only. */
export function regionKey(v: unknown): string {
  return String(v ?? "").trim().toLowerCase();
}

/**
 * The value per region of rows (regions in rIdx, numbers in vIdx, summed
 * when a region repeats), keyed by regionKey. Rows with no region or no
 * number are left out.
 */
export function regionValues(
  rows: readonly (readonly unknown[])[],
  rIdx: number,
  vIdx: number,
): Map<string, number> {
  const out = new Map<string, number>();
  for (const r of rows) {
    const k = regionKey(r[rIdx]);
    const raw = r[vIdx];
    const n = Number(raw);
    if (!k || raw === null || raw === undefined || raw === "" || !Number.isFinite(n)) continue;
    out.set(k, (out.get(k) ?? 0) + n);
  }
  return out;
}

/** The regions of the data that no feature of the map names: a wrong region_key or a spelling shows here. */
export function unmatchedRegions(values: ReadonlyMap<string, number>, featureKeys: readonly string[]): string[] {
  const names = new Set(featureKeys.map(regionKey));
  return [...values.keys()].filter((k) => !names.has(k));
}
