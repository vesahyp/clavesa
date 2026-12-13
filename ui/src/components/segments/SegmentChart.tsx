/**
 * SegmentChart — visitors per day of a segment, full width and 240 px
 * tall: new and returning visitors stacked (one segment), or A and B as
 * two lines (compare). With `all`, every visitor of the range is a thin
 * grey line behind the segment, for scale. Dates and counts on the axes; tap or drag to read
 * a day; notes as marked lines, tap a marker to read the note.
 */

import { useEffect, useRef, useState } from "react";

import type { ChartNote, EventSize } from "@/lib/queries";

const H = 240;
const M = { top: 18, right: 8, bottom: 22, left: 34 };
const day = (d: string) => new Date(`${d}T12:00:00Z`);
const short = (d: string) => day(d).toLocaleDateString("en-US", { month: "short", day: "numeric", timeZone: "UTC" });
const long = (d: string) =>
  day(d).toLocaleDateString("en-US", { weekday: "short", month: "short", day: "numeric", timeZone: "UTC" });
const count = (n: number) => n.toLocaleString("en-US");
const visitors = (n: number, people: boolean) =>
  `${count(n)} ${people ? (n === 1 ? "person" : "people") : n === 1 ? "visitor" : "visitors"}`;

/** A round maximum for the y axis whose half is round too. */
function niceMax(v: number): number {
  if (v <= 4) return 4;
  const p = 10 ** Math.floor(Math.log10(v));
  for (const m of [1, 1.2, 1.6, 2, 2.5, 3, 4, 5, 6, 8, 10]) if (m * p >= v) return Math.round(m * p);
  return 10 * p;
}

export function SegmentChart({
  a,
  b,
  all,
  colorA,
  colorB,
  colorReturning,
  notes,
  onNote,
  onDay,
  activeNote,
  people = false,
}: {
  a: EventSize;
  b?: EventSize;
  /** All visitors, drawn as a thin grey line behind the segment. */
  all?: EventSize;
  colorA: string;
  colorB: string;
  /** Returning visitors: a light step of A's hue (part of A). */
  colorReturning: string;
  notes: ChartNote[];
  onNote: (n: ChartNote | null) => void;
  /** The day last tapped or dragged to; stays set after the pointer leaves. */
  onDay?: (day: string) => void;
  activeNote?: string;
  /** Scope people: the numbers count people. */
  people?: boolean;
}) {
  const ref = useRef<HTMLDivElement | null>(null);
  const [w, setW] = useState(340);
  const [hover, setHover] = useState<number | null>(null);
  useEffect(() => {
    const el = ref.current;
    if (!el || typeof ResizeObserver === "undefined") return;
    setW(el.clientWidth || 340);
    const ro = new ResizeObserver(() => setW(el.clientWidth || 340));
    ro.observe(el);
    return () => ro.disconnect();
  }, []);

  const days = a.daily;
  const n = days.length;
  const pw = Math.max(10, w - M.left - M.right);
  const ph = H - M.top - M.bottom;
  const max = niceMax(Math.max(1, ...days.map((d) => d.visitors), ...(b ? b.daily.map((d) => d.visitors) : []), ...(all ? all.daily.map((d) => d.visitors) : [])));
  const step = n > 0 ? pw / n : pw;
  const xc = (i: number) => M.left + step * i + step / 2;
  const y = (v: number) => M.top + ph - (v / max) * ph;
  const barW = Math.max(1, step - 2);
  const pick = (clientX: number) => {
    const i = idxOf(clientX);
    setHover(i);
    if (i !== null && days[i]) onDay?.(days[i].day);
  };
  const idxOf = (clientX: number) => {
    const r = ref.current?.getBoundingClientRect();
    if (!r || n === 0) return null;
    const i = Math.floor((clientX - r.left - M.left) / step);
    return Math.min(n - 1, Math.max(0, i));
  };
  const line = (s: EventSize) => s.daily.map((d, i) => `${i ? "L" : "M"}${xc(i)},${y(d.visitors)}`).join("");
  const dayIndex = new Map(days.map((d, i) => [d.day, i]));
  const shown = notes.filter((x) => dayIndex.has(x.day));
  const h = hover !== null ? days[hover] : null;

  return (
    <div>
      <div data-testid="segments-readout" className="min-h-6 text-sm tabular-nums" aria-live="polite">
        {h ? (
          <>
            <span className="font-medium">{long(h.day)}</span>
            {b ? (
              <span className="text-muted-foreground">
                {" "}· A {visitors(h.visitors, people)} · B {visitors(b.daily[hover!]?.visitors ?? 0, people)}
              </span>
            ) : (
              <span className="text-muted-foreground">
                {" "}· {visitors(h.visitors, people)} · {count(h.new ?? 0)} new, {count(h.visitors - (h.new ?? 0))} returning
                {all && ` · all ${count(all.daily[hover!]?.visitors ?? 0)}`}
              </span>
            )}
          </>
        ) : (
          <span className="text-muted-foreground">Tap or drag on the chart to read a day</span>
        )}
      </div>
      <div ref={ref} data-testid="segments-chart" className="relative w-full select-none" style={{ touchAction: "pan-y" }}>
        <svg
          width={w}
          height={H}
          role="img"
          aria-label={`${people ? "People" : "Visitors"} per day, ${short(days[0]?.day ?? "")} to ${short(days[n - 1]?.day ?? "")}`}
          className="block"
          onPointerDown={(e) => pick(e.clientX)}
          onPointerMove={(e) => pick(e.clientX)}
          onPointerLeave={(e) => e.pointerType === "mouse" && setHover(null)}
        >
          {[0, max / 2, max].map((v) => (
            <g key={v}>
              <line x1={M.left} x2={M.left + pw} y1={y(v)} y2={y(v)} stroke="var(--border)" strokeWidth={1} />
              <text x={M.left - 6} y={y(v)} dy="0.32em" textAnchor="end" fontSize={11} fill="var(--muted-foreground)">
                {count(v)}
              </text>
            </g>
          ))}
          {n > 0 &&
            [0, Math.floor((n - 1) / 2), n - 1].map((i, k) => (
              <text
                key={k}
                x={xc(i)}
                y={H - 6}
                fontSize={11}
                textAnchor={k === 0 ? "start" : k === 2 ? "end" : "middle"}
                fill="var(--muted-foreground)"
              >
                {short(days[i].day)}
              </text>
            ))}
          {all && !b && (
            <path
              data-testid="segments-all-line"
              d={line(all)}
              fill="none"
              stroke="var(--muted-foreground)"
              strokeOpacity={0.7}
              strokeWidth={1.5}
              strokeLinejoin="round"
            />
          )}
          {!b &&
            days.map((d, i) => {
              const nw = d.new ?? 0;
              const ret = d.visitors - nw;
              const x = xc(i) - barW / 2;
              return (
                <g key={d.day} opacity={hover === null || hover === i ? 1 : 0.55}>
                  {nw > 0 && <rect x={x} y={y(nw)} width={barW} height={y(0) - y(nw)} rx={1} fill={colorA} />}
                  {ret > 0 && (
                    <rect
                      x={x}
                      y={y(d.visitors)}
                      width={barW}
                      height={Math.max(0, y(nw) - y(d.visitors) - (nw > 0 ? 2 : 0))}
                      rx={1}
                      fill={colorReturning}
                    />
                  )}
                </g>
              );
            })}
          {b && (
            <>
              <path d={line(a)} fill="none" stroke={colorA} strokeWidth={2} strokeLinejoin="round" />
              <path d={line(b)} fill="none" stroke={colorB} strokeWidth={2} strokeLinejoin="round" />
            </>
          )}
          {hover !== null && (
            <line x1={xc(hover)} x2={xc(hover)} y1={M.top} y2={M.top + ph} stroke="var(--foreground)" strokeOpacity={0.5} strokeWidth={1} />
          )}
          {shown.map((x) => {
            const cx = xc(dayIndex.get(x.day)!);
            const on = activeNote === x.id;
            return (
              <g
                key={x.id}
                data-testid="segments-note-marker"
                role="button"
                aria-label={`Note on ${short(x.day)}: ${x.text}`}
                onPointerDown={(e) => {
                  e.stopPropagation();
                  onNote(on ? null : x);
                }}
                className="cursor-pointer"
              >
                <line x1={cx} x2={cx} y1={M.top} y2={M.top + ph} stroke="var(--foreground)" strokeOpacity={0.7} strokeDasharray="3 3" />
                <circle cx={cx} cy={M.top - 7} r={on ? 6 : 5} fill={on ? "var(--foreground)" : "var(--card)"} stroke="var(--foreground)" strokeWidth={1.5} />
                <rect x={cx - 11} y={0} width={22} height={M.top + 4} fill="transparent" />
              </g>
            );
          })}
        </svg>
      </div>
      <div className="mt-1 flex flex-wrap items-center gap-x-4 gap-y-1 text-xs text-muted-foreground">
        {b ? (
          <>
            <Swatch color={colorA} label="A" />
            <Swatch color={colorB} label="B" />
          </>
        ) : (
          <>
            <Swatch color={colorA} label="New" />
            <Swatch color={colorReturning} label="Returning" />
            {all && (
              <span className="flex items-center gap-1.5">
                <span className="inline-block h-0.5 w-3 rounded-full bg-muted-foreground" aria-hidden />
                {people ? "All people" : "All visitors"}
              </span>
            )}
          </>
        )}
      </div>
    </div>
  );
}

function Swatch({ color, label }: { color: string; label: string }) {
  return (
    <span className="flex items-center gap-1.5">
      <span className="inline-block h-2.5 w-2.5 rounded-sm" style={{ background: color }} aria-hidden />
      {label}
    </span>
  );
}
