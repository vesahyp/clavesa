/**
 * AddStepSheet — the bottom sheet of "Add a step" (ADR-038 slice 4): what
 * could come next, ranked by how many of the segment each keeps, each with
 * its count and bar before the tap. In a segment with steps in order the
 * candidates are next steps (counted in order, in the When of the steps).
 * Under the list, the kinds, for a condition that is not listed. An event
 * with properties has a › that lists the values of each property, each
 * with the count the segment keeps with it (mockup A): a tap adds the
 * step "Did screen where name is signin".
 */

import { useState } from "react";
import * as DialogPrimitive from "@radix-ui/react-dialog";
import { ChevronLeft, ChevronRight } from "lucide-react";

import { KINDS, kindAvailable, kindLabel, newCondition } from "@/components/segments/ConditionSentence";
import { candidateLabel, whoWord } from "@/components/segments/describe";
import { addStep, isOrdered, MAX_SEQ_STEPS, sequenceIndex } from "@/components/segments/steps";
import { Button } from "@/components/ui/button";
import { useEventQuery, type EventCandidate, type EventCondition, type EventQueryResponse, type EventSegment, type SeqStep } from "@/lib/queries";
import { cn } from "@/lib/utils";

const count = (n: number) => n.toLocaleString("en-US");

export function AddStepSheet({
  open,
  onOpenChange,
  seg,
  size,
  next,
  choices,
  stale,
  onAdd,
  source,
  days,
  people = false,
  scope = "visitors",
}: {
  open: boolean;
  onOpenChange: (v: boolean) => void;
  seg: EventSegment;
  /** The segment's visitors now. */
  size: number | undefined;
  next: EventCandidate[];
  choices: EventQueryResponse["choices"] | undefined;
  stale: boolean;
  /** edit: the row to open for editing (a condition picked by kind). */
  onAdd: (s: EventSegment, edit?: { cond: number; step?: number }) => void;
  /** The source and range of the page's query, for the drill's own query. */
  source: string;
  days: number;
  /** The source can count people: "Signed in" is offered. */
  people?: boolean;
  /** What the page counts. */
  scope?: "visitors" | "people";
}) {
  // The event drilled into, and the property tab open in it.
  const [drill, setDrill] = useState<string | null>(null);
  const [tab, setTab] = useState("");
  const [search, setSearch] = useState("");
  const vq = useEventQuery(open && drill ? { v: 2, source, days, ...(scope === "people" ? { scope } : {}), segments: [seg], values: { name: drill } } : null);
  const vals = drill && vq.data?.segments[0]?.values?.name === drill ? vq.data.segments[0].values : undefined;
  const hasProps = (name: string | undefined) =>
    Boolean(name && Object.keys(choices?.events.find((e) => e.value === name)?.props ?? {}).length);
  const close = (v: boolean) => {
    if (!v) {
      setDrill(null);
      setSearch("");
    }
    onOpenChange(v);
  };
  const seqAt = sequenceIndex(seg);
  const stepping = isOrdered(seg) && (seg.conditions[seqAt].steps?.length ?? 0) < MAX_SEQ_STEPS;
  const anyOf = seg.match === "any" && !isOrdered(seg);
  // A candidate fits this segment: a step for a sequence, else a condition.
  const list = next.filter((c) => (stepping ? Boolean(c.step) : Boolean(c.condition)));
  const stepNo = stepping ? (seg.conditions[seqAt].steps?.length ?? 0) + 1 : 0;

  const addCondition = (c: EventCondition, edit = false) => {
    // A plain condition goes before the steps in order, so they stay last.
    const conditions = [...seg.conditions];
    const at = seqAt >= 0 ? seqAt : conditions.length;
    conditions.splice(at, 0, c);
    onAdd({ ...seg, conditions }, edit ? { cond: at } : undefined);
  };
  const add = (c: EventCandidate) => {
    setDrill(null);
    setSearch("");
    if (c.step) onAdd(addStep(seg, c.step));
    else if (c.condition) addCondition(c.condition);
  };
  const addKind = (kind: (typeof KINDS)[number]["kind"]) => {
    const c = newCondition(kind, choices);
    if (stepping && (kind === "pages" || kind === "event")) {
      const s: SeqStep = kind === "pages" ? { kind: "pages", ...(choices?.pages[0] ? { pattern: choices.pages[0].value } : {}) } : { kind: "event", name: c.name ?? "" };
      onAdd(addStep(seg, s), { cond: seqAt, step: stepNo - 1 });
    } else addCondition(c, true);
  };

  return (
    <DialogPrimitive.Root open={open} onOpenChange={close}>
      <DialogPrimitive.Portal>
        <DialogPrimitive.Overlay className="fixed inset-0 z-40 bg-black/60" />
        <DialogPrimitive.Content
          data-testid="segment-add-sheet"
          aria-describedby={undefined}
          className="fixed inset-x-0 bottom-0 z-50 mx-auto flex max-h-[80dvh] w-full max-w-2xl flex-col rounded-t-2xl border-t border-border bg-card pb-[env(safe-area-inset-bottom)] shadow-xl outline-none"
        >
          <div className="mx-auto mb-1 mt-2 h-1.5 w-10 rounded-full bg-muted-foreground/40" aria-hidden />
          <div className="flex items-baseline justify-between gap-3 px-4 pb-2">
            <DialogPrimitive.Title className="text-base font-semibold">{stepping ? `Add step ${stepNo}` : "Add a step"}</DialogPrimitive.Title>
            <span data-testid="segment-add-sheet-of" className="text-sm text-muted-foreground">
              {size === undefined ? "" : anyOf ? `${whoWord(scope === "people")} with it` : `keeps of ${count(size)}`}
            </span>
          </div>
          <div className="min-h-0 flex-1 overflow-y-auto overscroll-contain px-4 pb-4">
            {drill ? (
              <DrillList
                name={drill}
                vals={vals}
                loading={vq.isFetching || !vals}
                error={vq.isError ? (vq.error instanceof Error ? vq.error.message : String(vq.error)) : ""}
                size={size}
                tab={tab}
                onTab={setTab}
                search={search}
                onSearch={setSearch}
                onBack={() => {
                  setDrill(null);
                  setSearch("");
                }}
                onPick={add}
              />
            ) : list.length === 0 ? (
              <p className="py-3 text-sm text-muted-foreground">{stale || size === undefined ? "Counting…" : `Nothing else these ${whoWord(scope === "people")} did.`}</p>
            ) : (
              <ul data-testid="segment-candidates" className={cn("transition-opacity", stale && "opacity-60")}>
                {list.map((c, i) => {
                  const w = size ? Math.min(100, (c.visitors / size) * 100) : 0;
                  const ev = c.step?.kind === "event" ? c.step.name : c.condition?.kind === "event" ? c.condition.name : undefined;
                  const drillable = hasProps(ev) && !(c.step?.props?.length || c.condition?.props?.length);
                  return (
                    <li key={i} className="flex items-stretch">
                      <button
                        type="button"
                        data-testid="segment-candidate"
                        data-visitors={c.visitors}
                        onClick={() => add(c)}
                        className={cn(
                          "block min-w-0 flex-1 border-b border-border py-2.5 text-left text-base focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:py-2 pointer-fine:text-sm",
                          c.visitors === 0 && "text-muted-foreground",
                        )}
                      >
                        <span className="flex items-baseline justify-between gap-3">
                          <span data-testid="segment-candidate-label" className="min-w-0 break-words">
                            {candidateLabel(c)}
                          </span>
                          <span data-testid="segment-candidate-n" className="shrink-0 font-semibold tabular-nums text-primary">
                            {count(c.visitors)}
                          </span>
                        </span>
                        <span className="mt-1 block h-1 overflow-hidden rounded bg-secondary">
                          <span className="block h-full rounded bg-primary" style={{ width: `${w}%` }} />
                        </span>
                      </button>
                      {drillable && (
                        <button
                          type="button"
                          data-testid="segment-candidate-drill"
                          aria-label={`Values of ${ev}`}
                          onClick={() => {
                            setDrill(ev!);
                            setTab("");
                          }}
                          className="ml-1 inline-flex w-11 shrink-0 items-center justify-center border-b border-border text-muted-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:w-9 pointer-fine:hover:bg-secondary"
                        >
                          <ChevronRight className="h-5 w-5" />
                        </button>
                      )}
                    </li>
                  );
                })}
              </ul>
            )}
            {!drill && <p className="mt-4 text-sm text-muted-foreground">Or choose by kind</p>}
            <div data-testid="segment-kinds" className={cn("mt-2 grid grid-cols-2 gap-2", drill && "hidden")}>
              {KINDS.filter((k) => kindAvailable(k.kind, choices, people)).map((k) => (
                <Button key={k.kind} variant="secondary" className="min-h-11 justify-start pointer-fine:min-h-9" onClick={() => addKind(k.kind)}>
                  {kindLabel(k, choices)}
                </Button>
              ))}
            </div>
          </div>
        </DialogPrimitive.Content>
      </DialogPrimitive.Portal>
    </DialogPrimitive.Root>
  );
}

/** The values of one event's properties: a tab per property, "Any <event>" first. */
function DrillList({
  name,
  vals,
  loading,
  error,
  size,
  tab,
  onTab,
  search,
  onSearch,
  onBack,
  onPick,
}: {
  name: string;
  vals: import("@/lib/queries").EventValues | undefined | null;
  loading: boolean;
  error: string;
  size: number | undefined;
  tab: string;
  onTab: (k: string) => void;
  search: string;
  onSearch: (s: string) => void;
  onBack: () => void;
  onPick: (c: EventCandidate) => void;
}) {
  const keys = vals?.keys ?? [];
  const cur = keys.find((k) => k.key === tab) ?? keys[0];
  const shown = (cur?.values ?? []).filter((v) => !search || v.value.toLowerCase().includes(search.toLowerCase()));
  const row = (label: string, c: EventCandidate, testId: string, value?: string, muted?: boolean) => {
    const w = size ? Math.min(100, (c.visitors / size) * 100) : 0;
    return (
      <li key={testId + (value ?? "")}>
        <button
          type="button"
          data-testid={testId}
          data-value={value}
          data-visitors={c.visitors}
          onClick={() => onPick(c)}
          className={cn(
            "block w-full border-b border-border py-2.5 text-left text-base focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:py-2 pointer-fine:text-sm",
            muted && "text-muted-foreground",
          )}
        >
          <span className="flex items-baseline justify-between gap-3">
            <span className={cn("min-w-0 break-words", !muted && "font-mono")}>{label}</span>
            <span className="shrink-0 font-semibold tabular-nums text-primary">{count(c.visitors)}</span>
          </span>
          <span className="mt-1 block h-1 overflow-hidden rounded bg-secondary">
            <span className="block h-full rounded bg-primary" style={{ width: `${w}%` }} />
          </span>
        </button>
      </li>
    );
  };
  return (
    <div data-testid="segment-drill" data-event={name}>
      <button
        type="button"
        data-testid="segment-drill-back"
        onClick={onBack}
        className="-ml-1 mb-1 inline-flex h-10 items-center gap-1 text-base text-primary focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:h-8 pointer-fine:text-sm"
      >
        <ChevronLeft className="h-4 w-4" aria-hidden /> Events / <b className="font-mono">{name}</b>
      </button>
      {keys.length > 1 && (
        <div role="tablist" aria-label="Property" className="mb-2 flex flex-wrap gap-1.5">
          {keys.map((k) => (
            <button
              key={k.key}
              type="button"
              role="tab"
              data-testid="segment-drill-tab"
              aria-selected={k.key === cur?.key}
              onClick={() => {
                onTab(k.key);
                onSearch("");
              }}
              className={cn(
                "h-9 rounded-full px-3 font-mono text-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
                k.key === cur?.key ? "bg-primary text-primary-foreground" : "bg-secondary",
              )}
            >
              {k.key}
            </button>
          ))}
        </div>
      )}
      {(cur?.values.length ?? 0) > 8 && (
        <input
          type="search"
          data-testid="segment-drill-search"
          aria-label="Search values"
          placeholder="Search values"
          value={search}
          onChange={(e) => onSearch(e.target.value)}
          className="mb-1 h-11 w-full rounded-md border border-input bg-background px-3 text-base focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:h-9 pointer-fine:text-sm"
        />
      )}
      {error ? (
        <p role="alert" className="py-3 text-sm text-destructive">
          {error}
        </p>
      ) : !vals ? (
        <p className="py-3 text-sm text-muted-foreground">{loading ? "Counting…" : ""}</p>
      ) : (
        <ul data-testid="segment-drill-values" className={cn("transition-opacity", loading && "opacity-60")}>
          {row(`Any ${name}`, vals.any, "segment-drill-any", undefined, true)}
          {cur && <li className="pt-2 text-sm text-muted-foreground">{cur.key} is</li>}
          {shown.map((v) => row(v.value, v, "segment-drill-value", v.value))}
        </ul>
      )}
    </div>
  );
}
