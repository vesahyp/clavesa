/**
 * Segments — the segment builder, version 2 (ADR-038), on one screen,
 * the segment as the subject: a summary bar that says the segment in
 * plain words and its size, the conditions as chips under it (tap one to
 * edit it), the segment's chart (all visitors only as a grey line behind
 * it, on "Compare with all visitors"), and one toggle to compare with a
 * second segment. The data is the workspace's Ready event
 * table, picked without asking when there is only one.
 */

import { useEffect, useMemo, useState } from "react";
import { useSearchParams } from "react-router-dom";
import { useQueryClient } from "@tanstack/react-query";
import { Filter, Table2, Trash2 } from "lucide-react";

import { useChrome, type PageChrome } from "@/components/PageChrome";
import { Breakdown } from "@/components/segments/Breakdown";
import { ChartNotes } from "@/components/segments/ChartNotes";
import { DataChoice } from "@/components/segments/DataChoice";
import { MemberList } from "@/components/segments/MemberList";
import { SegmentChart } from "@/components/segments/SegmentChart";
import { ConditionChips } from "@/components/segments/ConditionChips";
import { StepColumn } from "@/components/segments/StepColumn";
import { segmentSentence, whoWord } from "@/components/segments/describe";
import { SERIES_PALETTE } from "@/components/dashboards/chartKit";
import { Button } from "@/components/ui/button";
import { Skeleton } from "@/components/ui/skeleton";
import {
  deleteEventSegment,
  saveEventSegment,
  savedEventSegmentsKey,
  useSavedEventSegments,
  useChartNotes,
  useEventQuery,
  type ChartNote,
  useSegmentSources,
  useSegmentTables,
  type EventQueryBody,
  type EventSegment,
  type EventQueryResponse,
} from "@/lib/queries";

type EventChoicesT = EventQueryResponse["choices"];
import { cn } from "@/lib/utils";

const CHROME: PageChrome = { breadcrumbs: [{ label: "Segments", to: "/segments" }] };
const COLOR_A = SERIES_PALETTE[0];
const COLOR_B = SERIES_PALETTE[1];
// Returning visitors are part of A: a light step of A's blue, apart from
// the new ones by lightness on both card surfaces.
const COLOR_A_RETURNING = "#8ab8f8";
const RANGES = [
  { days: 7, label: "Last 7 days" },
  { days: 30, label: "Last 30 days" },
  { days: 90, label: "Last 90 days" },
];
const EMPTY: EventSegment = { match: "all", conditions: [] };

function useDebounced<T>(value: T, ms: number): T {
  const [v, setV] = useState(value);
  useEffect(() => {
    const id = window.setTimeout(() => setV(value), ms);
    return () => window.clearTimeout(id);
  }, [value, ms]);
  return v;
}

const count = (n: number) => n.toLocaleString("en-US");
function pct(part: number, whole: number): string {
  if (whole <= 0) return "0%";
  const v = (part / whole) * 100;
  return v > 0 && v < 1 ? "<1%" : `${Math.round(v)}%`;
}

export function Segments() {
  useChrome(CHROME);
  const [params, setParams] = useSearchParams();
  const sources = useSegmentSources();
  const list = sources.data?.events ?? [];
  const wanted = params.get("source") ?? "";
  const source = list.find((s) => s.slug === wanted) ?? list[0];

  const [days, setDays] = useState(30);
  const [a, setA] = useState<EventSegment>(EMPTY);
  const [b, setB] = useState<EventSegment>(EMPTY);
  const [compare, setCompare] = useState(false);
  // All visitors as a grey line behind the segment's chart.
  const [withAll, setWithAll] = useState(false);
  // The saved segment last opened or saved: Save offers its name again.
  const [opened, setOpened] = useState("");
  const [choosing, setChoosing] = useState(false);
  // What the page counts: visitors, or people when the source can.
  const [pick, setPick] = useState<"visitors" | "people">("visitors");
  const scope = source?.people ? pick : "visitors";
  const people = scope === "people";

  // The server counts the days back from the newest day of the data.
  const bodyNow: EventQueryBody | null = source
    ? { v: 2, source: source.slug, days, ...(people ? { scope } : {}), next: true, segments: compare ? [a, b] : [a] }
    : null;
  const key = useDebounced(bodyNow ? JSON.stringify(bodyNow) : "", 250);
  const body = useMemo(() => (key ? (JSON.parse(key) as EventQueryBody) : null), [key]);
  const q = useEventQuery(body);
  const data = q.data;
  // Scope people: the member list of segment A (ADR-042), its own query
  // so the size and the chart do not wait for it.
  const membersBody = useMemo<EventQueryBody | null>(
    () => (body && body.scope === "people" ? { v: 2, source: body.source, days: body.days, scope: "people", members: true, segments: [body.segments[0]] } : null),
    [body],
  );
  const mq = useEventQuery(membersBody);
  // The values to choose from stay while a new answer loads or fails.
  const [choices, setChoices] = useState<EventChoicesT | undefined>(undefined);
  useEffect(() => {
    if (data?.choices) setChoices(data.choices);
  }, [data?.choices]);

  let content;
  if (sources.isPending) {
    content = <Skeleton className="h-40 w-full" />;
  } else if (sources.isError) {
    content = <ErrorLine text={sources.error instanceof Error ? sources.error.message : String(sources.error)} />;
  } else if (!source) {
    content = <NoSource />;
  } else {
    content = (
      <div className="space-y-4">
        <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-sm text-muted-foreground">
          <button
            type="button"
            data-testid="segments-data"
            aria-expanded={choosing}
            onClick={() => setChoosing((v) => !v)}
            className="flex h-9 items-center gap-1 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
          >
            Data:
            <span data-testid="segments-source" className="text-base text-primary underline underline-offset-4 pointer-fine:text-sm">
              {source.title || source.slug}
            </span>
          </button>
          <select
            aria-label="Date range"
            data-testid="segments-range"
            value={days}
            onChange={(e) => setDays(Number(e.target.value))}
            className="h-9 cursor-pointer appearance-none bg-transparent text-base text-primary underline underline-offset-4 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:text-sm"
          >
            {RANGES.map((r) => (
              <option key={r.days} value={r.days}>
                {r.label}
              </option>
            ))}
          </select>
          {source.people && (
            <div data-testid="segments-scope" role="radiogroup" aria-label="Count" className="flex rounded-full border border-border p-0.5">
              {(["visitors", "people"] as const).map((s) => (
                <button
                  key={s}
                  type="button"
                  role="radio"
                  aria-checked={scope === s}
                  data-testid={`segments-scope-${s}`}
                  onClick={() => setPick(s)}
                  className={cn(
                    "h-8 rounded-full px-3 text-base focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:text-sm",
                    scope === s ? "bg-primary text-primary-foreground" : "text-muted-foreground",
                  )}
                >
                  {s === "people" ? "People" : "Visitors"}
                </button>
              ))}
            </div>
          )}
          {data?.truncated && data.range.min && (
            <span data-testid="segments-truncated">Data from {data.range.min}</span>
          )}
        </div>

        {choosing && (
          <DataChoice
            sources={list}
            current={source.slug}
            onPick={(slug) => {
              setChoosing(false);
              if (slug === source.slug) return;
              const next = new URLSearchParams(params);
              next.set("source", slug);
              setParams(next, { replace: true });
              setChoices(undefined);
              setA(EMPTY);
              setB(EMPTY);
              setOpened("");
              setPick("visitors");
            }}
          />
        )}

        <Summary data={data} compare={compare} a={a} b={b} stale={q.isPlaceholderData} people={people} />

        {compare && (
          <h2 className="text-sm font-semibold" style={{ color: COLOR_A }}>
            Segment A
          </h2>
        )}
        <StepColumn
          color={COLOR_A}
          seg={a}
          onChange={setA}
          total={data?.total.visitors}
          size={data ? (data.segments[0]?.visitors ?? data.total.visitors) : undefined}
          steps={data?.segments[0]?.steps ?? []}
          next={data?.segments[0]?.next ?? []}
          choices={choices}
          sessions={source.sessions}
          stale={q.isPlaceholderData}
          source={source.slug}
          days={days}
          people={source.people}
          scope={scope}
        />

        {a.conditions.length > 0 && (
          <div>
            <SaveRow source={source.slug} seg={a} scope={scope} name={opened} onSaved={setOpened} />
          </div>
        )}

        <ChartCard
          data={data}
          compare={compare}
          a={a}
          stale={q.isPlaceholderData}
          days={days}
          withAll={withAll}
          onWithAll={setWithAll}
          people={people}
        />
        {q.isError && <ErrorLine text={q.error instanceof Error ? q.error.message : String(q.error)} />}
        {data?.segments[0]?.top && (
          <Breakdown
            top={data.segments[0].top}
            color={COLOR_A}
            label={compare ? `Segment A: what its ${whoWord(people)} did` : a.conditions.length > 0 ? `What these ${whoWord(people)} did` : `What all ${whoWord(people)} did`}
          />
        )}

        {people && (
          <MemberList
            members={mq.data?.segments[0]?.members}
            loading={mq.isPending}
            stale={mq.isPlaceholderData || mq.data?.scope !== "people"}
            cli={`clavesa segments members --source ${source.slug} --start ${mq.data?.range.start ?? ""} --end ${mq.data?.range.end ?? ""} --segment '${JSON.stringify(a)}' --csv`}
            filename={`members-${source.slug}-${mq.data?.range.start ?? ""}-${mq.data?.range.end ?? ""}.csv`}
          />
        )}
        {mq.isError && <ErrorLine text={mq.error instanceof Error ? mq.error.message : String(mq.error)} />}

        <label className="flex min-h-11 cursor-pointer items-center gap-3 text-base pointer-fine:text-sm">
          <input
            type="checkbox"
            role="switch"
            data-testid="segments-compare"
            checked={compare}
            onChange={(e) => {
              setCompare(e.target.checked);
              if (e.target.checked && b.conditions.length === 0) setB(a);
            }}
            className="h-5 w-5 accent-[var(--primary)]"
          />
          Compare with B
        </label>

        {compare && (
          <ConditionChips label="B" color={COLOR_B} seg={b} onChange={setB} choices={choices} sessions={source.sessions} people={source.people} testId="segment-b" />
        )}

        <SavedList
          source={source.slug}
          current={opened}
          onOpen={(x) => {
            setA(x.segment);
            if (source.people) setPick(x.scope === "people" ? "people" : "visitors");
            setOpened(x.name);
            window.scrollTo({ top: 0, behavior: "smooth" });
          }}
          onDeleted={(name) => {
            if (name.toLowerCase() === opened.toLowerCase()) setOpened("");
          }}
        />
      </div>
    );
  }

  return (
    <div data-testid="segments-page" className="mx-auto w-full max-w-2xl px-4 py-6 md:px-6 md:py-8">
      <h1 className="mb-3 font-mono text-2xl font-semibold tracking-tight">Segments</h1>
      {content}
    </div>
  );
}

/**
 * The summary bar: the segment in plain words and its size, kept in view
 * at the top while the page scrolls.
 */
function Summary({
  data,
  compare,
  a,
  b,
  stale,
  people,
}: {
  data: ReturnType<typeof useEventQuery>["data"];
  compare: boolean;
  a: EventSegment;
  b: EventSegment;
  stale: boolean;
  people: boolean;
}) {
  return (
    <div
      data-testid="segments-summary"
      className={cn(
        "sticky top-0 z-20 -mx-4 border-b border-border bg-background/95 px-4 py-2 backdrop-blur transition-opacity md:-mx-6 md:px-6",
        stale && "opacity-60",
      )}
    >
      {!data ? (
        <Skeleton className="h-12 w-full" />
      ) : compare && data.segments[1] ? (
        <div className="space-y-1">
          <Line label="A" color={COLOR_A} seg={a} people={people} n={data.segments[0]?.visitors ?? 0} total={data.total.visitors} noVisit={data.segments[0]?.no_visit} testId="segments-size-a" />
          <Line label="B" color={COLOR_B} seg={b} people={people} n={data.segments[1].visitors} total={data.total.visitors} noVisit={data.segments[1].no_visit} testId="segments-size-b" />
        </div>
      ) : (
        <Line
          color={COLOR_A}
          seg={a}
          people={people}
          n={data.segments[0]?.visitors ?? data.total.visitors}
          total={data.total.visitors}
          noVisit={data.segments[0] ? data.segments[0].no_visit : data.total.no_visit}
          testId="segments-size-a"
        />
      )}
    </div>
  );
}

function Line({
  label,
  color,
  seg,
  n,
  total,
  testId,
  people,
  noVisit = 0,
}: {
  label?: string;
  color: string;
  seg: EventSegment;
  n: number;
  total: number;
  testId: string;
  people: boolean;
  /** Users of the app's user store that match but have no visit in the
   * range (scope people, ADR-041): shown apart, never in n or total. */
  noVisit?: number;
}) {
  const narrowed = seg.conditions.length > 0;
  return (
    <>
      <p data-testid={testId} className="text-base leading-snug pointer-fine:text-sm">
        {label && (
          <span className="mr-1.5 font-semibold" style={{ color }}>
            {label}
          </span>
        )}
        <span data-testid={`${testId}-text`}>{segmentSentence(seg, people)}:</span>{" "}
        <span data-testid={`${testId}-n`} className="text-xl font-semibold tabular-nums" style={{ color: narrowed ? color : undefined }}>
          {count(n)}
        </span>
        {narrowed && (
          <span className="text-muted-foreground">
            {" "}
            of {count(total)} ({pct(n, total)})
          </span>
        )}
      </p>
      {people && noVisit > 0 && (
        <p data-testid={`${testId}-no-visit`} className="text-sm text-muted-foreground pointer-fine:text-xs">
          Not counted: {count(noVisit)} {narrowed ? "matching " : ""}{noVisit === 1 ? "account" : "accounts"} with no visit in this range
        </p>
      )}
    </>
  );
}

function ChartCard({
  data,
  compare,
  a,
  stale,
  days,
  withAll,
  onWithAll,
  people,
}: {
  data: ReturnType<typeof useEventQuery>["data"];
  compare: boolean;
  a: EventSegment;
  stale: boolean;
  days: number;
  withAll: boolean;
  onWithAll: (v: boolean) => void;
  people: boolean;
}) {
  const notes = useChartNotes();
  const [note, setNote] = useState<ChartNote | null>(null);
  const [pickedDay, setPickedDay] = useState<string | null>(null);
  if (!data) return <Skeleton className="h-72 w-full" />;
  const total = data.total;
  const [sa, sb] = data.segments;
  const narrowed = a.conditions.length > 0;
  const showAll = narrowed && !compare && withAll;
  return (
    <div
      data-testid="segments-chart-card"
      className={cn("rounded-lg border border-border bg-card p-4 transition-opacity", stale && "opacity-60")}
    >
      <SegmentChart
        a={sa ?? total}
        b={compare ? sb : undefined}
        all={showAll ? total : undefined}
        colorA={COLOR_A}
        colorB={COLOR_B}
        colorReturning={COLOR_A_RETURNING}
        notes={notes.data?.notes ?? []}
        activeNote={note?.id}
        people={people}
        onNote={setNote}
        onDay={setPickedDay}
      />
      {narrowed && !compare && (
        <label className="mt-1 flex min-h-11 cursor-pointer items-center gap-3 text-sm pointer-fine:min-h-8">
          <input
            type="checkbox"
            role="switch"
            data-testid="segments-compare-all"
            checked={withAll}
            onChange={(e) => onWithAll(e.target.checked)}
            className="h-5 w-5 accent-[var(--primary)]"
          />
          Compare with all {whoWord(people)}
        </label>
      )}
      {!compare && (
        <p data-testid="segments-new-note" className="mt-1 text-xs text-muted-foreground">
          New: first seen in the {days === 1 ? "day" : `last ${days} days`}. {people ? "People" : "Visitors"} from before that count as new.
        </p>
      )}
      <div className="mt-2">
        <ChartNotes
          active={note}
          canEdit={notes.data?.can_edit ?? false}
          defaultDay={pickedDay && a_in(data, pickedDay) ? pickedDay : data.range.end}
          onClose={() => setNote(null)}
        />
      </div>
    </div>
  );
}

function a_in(data: NonNullable<ReturnType<typeof useEventQuery>["data"]>, day: string) {
  return data.total.daily.some((d) => d.day === day);
}

/** Save: one button, then a name. A name already saved is replaced. */
function SaveRow({
  source,
  seg,
  name,
  onSaved,
  scope,
}: {
  source: string;
  seg: EventSegment;
  scope: "visitors" | "people";
  name: string;
  onSaved: (name: string) => void;
}) {
  const qc = useQueryClient();
  const [open, setOpen] = useState(false);
  const [text, setText] = useState("");
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState("");
  if (seg.conditions.length === 0) return null;
  const submit = async () => {
    const n = text.trim();
    if (!n) return;
    setBusy(true);
    setErr("");
    try {
      const list = await saveEventSegment(source, n, seg, scope);
      qc.setQueryData(savedEventSegmentsKey(source), list);
      onSaved(n);
      setOpen(false);
    } catch (e) {
      setErr(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  };
  if (!open) {
    return (
      <Button
        variant="secondary"
        className="min-h-11 pointer-fine:min-h-9"
        data-testid="segment-save"
        onClick={() => {
          setText(name);
          setErr("");
          setOpen(true);
        }}
      >
        Save
      </Button>
    );
  }
  return (
    <form
      data-testid="segment-save-form"
      className="space-y-2"
      onSubmit={(e) => {
        e.preventDefault();
        void submit();
      }}
    >
      <div className="flex gap-2">
        <input
          autoFocus
          aria-label="Name"
          data-testid="segment-save-name"
          placeholder="Name"
          maxLength={100}
          value={text}
          onChange={(e) => setText(e.target.value)}
          className="h-11 min-w-0 flex-1 rounded-md border border-input bg-background px-3 text-base focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:h-9 pointer-fine:text-sm"
        />
        <Button type="submit" className="min-h-11 pointer-fine:min-h-9" disabled={busy || !text.trim()} data-testid="segment-save-ok">
          Save
        </Button>
        <Button type="button" variant="ghost" className="min-h-11 pointer-fine:min-h-9" onClick={() => setOpen(false)}>
          Cancel
        </Button>
      </div>
      {err && <ErrorLine text={err} />}
    </form>
  );
}

/** The saved segments: tap a name to open it, the bin to delete it. */
function SavedList({
  source,
  current,
  onOpen,
  onDeleted,
}: {
  source: string;
  current: string;
  onOpen: (x: { name: string; segment: EventSegment; scope?: string }) => void;
  onDeleted: (name: string) => void;
}) {
  const qc = useQueryClient();
  const saved = useSavedEventSegments(source);
  const [err, setErr] = useState("");
  const list = saved.data ?? [];
  if (saved.isError) {
    return <ErrorLine text={saved.error instanceof Error ? saved.error.message : String(saved.error)} />;
  }
  if (list.length === 0) return null;
  return (
    <section data-testid="segments-saved" aria-label="Saved segments" className="space-y-1 border-t border-border pt-3">
      <h2 className="text-sm font-semibold text-muted-foreground">Saved</h2>
      <ul>
        {list.map((x) => {
          const isCurrent = x.name.toLowerCase() === current.toLowerCase();
          return (
            <li key={x.name} data-testid="segments-saved-item" className="flex items-center">
              <button
                type="button"
                data-testid="segments-saved-open"
                aria-current={isCurrent || undefined}
                onClick={() => onOpen(x)}
                className={cn(
                  "min-h-11 flex-1 truncate text-left text-base underline-offset-4 hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:min-h-9 pointer-fine:text-sm",
                  isCurrent ? "font-semibold text-foreground" : "text-primary",
                )}
              >
                {x.name}
              </button>
              <button
                type="button"
                aria-label={`Delete ${x.name}`}
                data-testid="segments-saved-delete"
                onClick={async () => {
                  if (!window.confirm(`Delete "${x.name}"?`)) return;
                  setErr("");
                  try {
                    const next = await deleteEventSegment(source, x.name);
                    qc.setQueryData(savedEventSegmentsKey(source), next);
                    onDeleted(x.name);
                  } catch (e) {
                    setErr(e instanceof Error ? e.message : String(e));
                  }
                }}
                className="flex h-11 w-11 items-center justify-center rounded-md text-muted-foreground hover:text-destructive focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:h-9 pointer-fine:w-9"
              >
                <Trash2 className="h-4 w-4" aria-hidden />
              </button>
            </li>
          );
        })}
      </ul>
      {err && <ErrorLine text={err} />}
    </section>
  );
}

function ErrorLine({ text }: { text: string }) {
  return (
    <p role="alert" className="rounded-md border border-destructive/40 bg-destructive/10 px-3 py-2 text-sm text-destructive">
      {text}
    </p>
  );
}

/**
 * No event data in this workspace: say so. Other workspaces are not
 * listed here: the picker at the top switches. An admin also gets "Choose a table": the same data choice as on a
 * workspace with data, so a table and its columns can be set up here.
 */
function NoSource() {
  const tables = useSegmentTables(true);
  const canMap = tables.data?.can_map ?? false;
  const [choosing, setChoosing] = useState(false);
  return (
    <div className="space-y-4">
      <div data-testid="segments-empty" className="space-y-4 rounded-lg border border-border bg-card p-4">
        <div className="flex items-start gap-3 text-sm">
          <Filter className="mt-0.5 h-4 w-4 shrink-0 text-muted-foreground" aria-hidden />
          <p>
            This workspace has no visitor data for segments yet.
            {canMap && " Choose a table with visitor events."}
          </p>
        </div>
        {canMap && (
          <Button
            variant={choosing ? "secondary" : "default"}
            className="min-h-11 w-full pointer-fine:min-h-9 pointer-fine:w-auto"
            data-testid="segments-empty-choose"
            aria-expanded={choosing}
            onClick={() => setChoosing((v) => !v)}
          >
            <Table2 /> Choose a table
          </Button>
        )}
        {choosing && (
          <DataChoice
            sources={[]}
            current=""
            onPick={(slug) => {
              window.location.search = `?source=${encodeURIComponent(slug)}`;
            }}
          />
        )}
      </div>
    </div>
  );
}
