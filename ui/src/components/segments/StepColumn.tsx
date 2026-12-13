/**
 * StepColumn — the conditions of a segment as a column of narrowing
 * steps (ADR-038 slice 4, mockup C): All visitors first, then each
 * condition with its bar, its count and share of the step before, what it
 * counts alone and how many it removes. "In this order" turns the page and
 * event steps into one sequence, so the column is a real funnel. "Add a
 * step" opens a sheet that ranks what could come next by how many of the
 * segment each keeps, with the counts shown before the tap.
 */

import { useState } from "react";
import { Clock, Plus, X } from "lucide-react";

import { AddStepSheet } from "@/components/segments/AddStepSheet";
import { ConditionSentence } from "@/components/segments/ConditionSentence";
import { StepSentence } from "@/components/segments/StepSentence";
import {
  conditionChip,
  conditionPhrase,
  filtersOf,
  SEQ_WHEN,
  seqWhenOf,
  sentence,
  stepPhrase,
  WITHIN,
  withinOf,
} from "@/components/segments/describe";
import {
  isOrdered,
  MAX_SEQ_STEPS,
  onlySplit,
  sequenceIndex,
  setStep,
  stepCount,
  stepRows,
  toOrdered,
  toPlain,
  type StepRow,
} from "@/components/segments/steps";
import { Button } from "@/components/ui/button";
import type { EventCandidate, EventCondition, EventQueryResponse, EventSegment, EventStep } from "@/lib/queries";
import { cn } from "@/lib/utils";

const count = (n: number) => n.toLocaleString("en-US");
function pct(part: number, whole: number): string {
  if (whole <= 0) return "0%";
  const v = (part / whole) * 100;
  return v > 0 && v < 1 ? "<1%" : `${Math.round(v)}%`;
}

const chip =
  "inline-flex h-10 max-w-full items-center gap-1 rounded-full border px-3 text-base focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:h-8 pointer-fine:text-sm";

export function StepColumn({
  color,
  seg,
  onChange,
  total,
  size,
  steps,
  next,
  choices,
  sessions = true,
  stale,
  source,
  days,
  people = false,
  scope = "visitors",
}: {
  color: string;
  seg: EventSegment;
  onChange: (s: EventSegment) => void;
  /** All visitors in the range. */
  total: number | undefined;
  /** The segment's visitors. */
  size: number | undefined;
  /** The server's rows for this segment, one per row of stepRows. */
  steps: EventStep[];
  next: EventCandidate[];
  choices: EventQueryResponse["choices"] | undefined;
  /** The source has a session column. */
  sessions?: boolean;
  stale: boolean;
  /** The source and range of the page's query (the sheet's drill asks its own). */
  source: string;
  days: number;
  /** The source can count people: "Signed in" is offered. */
  people?: boolean;
  /** What the page counts. */
  scope?: "visitors" | "people";
}) {
  // The row open for editing, "when" for the scope, "sheet" for Add a step.
  const [open, setOpen] = useState<number | "when" | "sheet" | null>(null);
  const rows = stepRows(seg);
  const ordered = isOrdered(seg);
  const seqAt = sequenceIndex(seg);
  const seq = seqAt >= 0 ? seg.conditions[seqAt] : undefined;
  // The last row in a word or two, for "→ map 2": the step's value, else its name.
  const rowShort = (r: StepRow): string => {
    const c = seg.conditions[r.cond];
    const x = r.step !== undefined ? c.steps?.[r.step] : c;
    if (!x) return "";
    if (x.kind === "pages") return x.pattern || "a page";
    const f = filtersOf(x).find((f) => f.values?.length && f.op !== "is_not" && f.op !== "not_contains");
    return f?.values?.[0] ?? (x.kind === "event" ? (x.name ?? "") : conditionChip(c));
  };
  // The answer belongs to this segment only when it has a row for each row.
  const known = steps.length === rows.length && total !== undefined;
  const anyOf = seg.match === "any" && !ordered;
  const canOrder = !ordered && stepCount(seg) >= 2 && stepCount(seg) <= MAX_SEQ_STEPS;
  const tooMany = !ordered && stepCount(seg) > MAX_SEQ_STEPS;

  const setCond = (i: number, c: EventCondition | null) => {
    const conditions = c ? seg.conditions.map((x, j) => (j === i ? c : x)) : seg.conditions.filter((_, j) => j !== i);
    const next = { ...seg, conditions };
    // One split per segment: a new split removes the one before.
    onChange(c?.split && c.split !== seg.conditions[i]?.split ? onlySplit(next, i) : next);
  };

  return (
    <section data-testid="segment-a" aria-label="Steps" className="space-y-2">
      <ol data-testid="segment-steps" className={cn("transition-opacity", stale && "opacity-60")}>
        <Row
          testId="segment-step-all"
          label={scope === "people" ? "All people" : "All visitors"}
          n={total}
          of={total}
          barColor="var(--muted-foreground)"
          color={color}
          sub={null}
          share={null}
        />
        {rows.map((r, idx) => {
          const c = seg.conditions[r.cond];
          const step = r.step !== undefined ? c.steps?.[r.step] : undefined;
          const label = step ? sentence(stepPhrase(step)) : sentence(conditionPhrase(c));
          const here = known ? steps[idx] : undefined;
          const before = idx === 0 ? total : known ? steps[idx - 1].visitors : undefined;
          let sub: string | null = null;
          if (here && before !== undefined) {
            const diff = anyOf ? here.visitors - before : before - here.visitors;
            sub = `Alone: ${count(here.alone)}`;
            if (idx > 0 || !anyOf) sub += anyOf ? ` · adds ${count(Math.max(0, diff))}` : ` · removes ${count(Math.max(0, diff))}`;
          }
          return (
            <li key={`${r.cond}-${r.step ?? "c"}`}>
              {idx > 0 && !ordered && seqAt !== r.cond && (
                <button
                  type="button"
                  data-testid="segment-join"
                  aria-label={`${anyOf ? "or" : "and"}: tap to match ${anyOf ? "all" : "any"} conditions`}
                  onClick={() => onChange({ ...seg, match: anyOf ? "all" : "any" })}
                  className="h-8 px-1 text-sm text-muted-foreground underline underline-offset-4 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                >
                  {anyOf ? "or" : "and"}
                </button>
              )}
              {step && r.step! > 0 && <p className="pt-1 text-sm text-muted-foreground">then</p>}
              <Row
                testId="segment-step"
                label={label}
                badge={step ? String(r.step! + 1) : undefined}
                n={here?.visitors}
                of={total}
                share={here && before ? pct(here.visitors, before) : null}
                color={color}
                barColor={color}
                sub={sub}
                expanded={open === idx}
                onTap={() => setOpen(open === idx ? null : idx)}
              />
              {(step ? step.split : c.split) && (
                <SplitRows
                  splitKey={(step ? step.split : c.split)!}
                  rows={here?.split ?? []}
                  of={here?.visitors}
                  last={idx < rows.length - 1 && known ? rowShort(rows[rows.length - 1]) : undefined}
                  color={color}
                  onClear={() => {
                    if (step && r.step !== undefined) {
                      const s = { ...step };
                      delete s.split;
                      onChange(setStep(seg, r.cond, r.step, s));
                    } else {
                      const x = { ...c };
                      delete x.split;
                      setCond(r.cond, x);
                    }
                  }}
                />
              )}
              {open === idx && (
                <div data-testid="segment-chip-editor" className="space-y-2 pb-3">
                  {step && r.step !== undefined ? (
                    <StepSentence
                      step={step}
                      choices={choices}
                      onChange={(s) => {
                        const next = setStep(seg, r.cond, r.step!, s);
                        onChange(s?.split && s.split !== step.split ? onlySplit(next, r.cond, r.step) : next);
                      }}
                      onRemove={() => {
                        onChange(setStep(seg, r.cond, r.step!, null));
                        setOpen(null);
                      }}
                    />
                  ) : (
                    <ConditionSentence
                      cond={c}
                      choices={choices}
                      onChange={(x) => setCond(r.cond, x)}
                      onRemove={() => {
                        setCond(r.cond, null);
                        setOpen(null);
                      }}
                    />
                  )}
                  <Button variant="secondary" className="min-h-11 pointer-fine:min-h-9" data-testid="segment-chip-done" onClick={() => setOpen(null)}>
                    Done
                  </Button>
                </div>
              )}
            </li>
          );
        })}
      </ol>

      <div className="flex flex-wrap items-center gap-2">
        <button
          type="button"
          data-testid="segment-add-condition"
          disabled={!choices}
          aria-expanded={open === "sheet"}
          onClick={() => setOpen("sheet")}
          className={cn(
            chip,
            "disabled:opacity-50",
            seg.conditions.length === 0 ? "border-primary bg-primary text-primary-foreground" : "border-dashed border-border text-primary",
          )}
        >
          <Plus className="h-4 w-4" aria-hidden /> Add a step
        </button>
        {seg.conditions.length > 0 && (
          <WhenChip seg={seg} seq={seq} open={open === "when"} color={color} onToggle={() => setOpen(open === "when" ? null : "when")} />
        )}
      </div>

      {(canOrder || ordered || tooMany) && (
        <label className="flex min-h-11 cursor-pointer items-start gap-3 py-1 text-base pointer-fine:min-h-8 pointer-fine:text-sm">
          <input
            type="checkbox"
            role="switch"
            data-testid="segment-ordered"
            checked={ordered}
            disabled={tooMany}
            onChange={(e) => {
              onChange(e.target.checked ? toOrdered(seg) : toPlain(seg));
              setOpen(null);
            }}
            className="mt-0.5 h-5 w-5 shrink-0 accent-[var(--primary)]"
          />
          <span>
            In this order
            <span className="block text-sm text-muted-foreground">
              {tooMany
                ? `At most ${MAX_SEQ_STEPS} page or event steps can be in order.`
                : ordered
                  ? "Each step after the one before: a funnel."
                  : "Page and event steps one after the other, as a funnel."}
            </span>
          </span>
        </label>
      )}

      {open === "when" && (
        <WhenOptions
          seg={seg}
          seqAt={seqAt}
          sessions={sessions}
          onChange={(s) => {
            onChange(s);
            setOpen(null);
          }}
        />
      )}

      <AddStepSheet
        open={open === "sheet"}
        onOpenChange={(v) => setOpen(v ? "sheet" : null)}
        seg={seg}
        size={size}
        next={next}
        choices={choices}
        stale={stale}
        source={source}
        days={days}
        people={people}
        scope={scope}
        onAdd={(s, edit) => {
          onChange(s);
          const at = edit ? stepRows(s).findIndex((r) => r.cond === edit.cond && r.step === edit.step) : -1;
          setOpen(at >= 0 ? at : null);
        }}
      />
    </section>
  );
}

/** The rows of a split step: a bar per value, and how many of each reach the last step. */
function SplitRows({
  splitKey,
  rows,
  of,
  last,
  color,
  onClear,
}: {
  splitKey: string;
  rows: { value: string; visitors: number; last: number }[];
  of: number | undefined;
  /** The last row in a word, when this row is not it. */
  last: string | undefined;
  color: string;
  onClear: () => void;
}) {
  const both = of !== undefined && rows.reduce((a, r) => a + r.visitors, 0) > of;
  return (
    <div data-testid="segment-split-rows" className="mb-2 ml-7 border-l-2 border-border pl-3">
      <span className="my-1 inline-flex h-8 items-center gap-1 rounded-full border border-primary/50 bg-primary/10 pl-3 text-sm">
        split by <span className="font-mono">{splitKey}</span>
        <button
          type="button"
          aria-label={`Remove split by ${splitKey}`}
          data-testid="segment-split-clear"
          onClick={onClear}
          className="inline-flex h-8 w-8 items-center justify-center rounded-full text-muted-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
        >
          <X className="h-3.5 w-3.5" />
        </button>
      </span>
      {rows.length === 0 ? (
        <p className="py-1 text-sm text-muted-foreground">No {splitKey} at this step.</p>
      ) : (
        <ul>
          {rows.map((s) => (
            <li
              key={s.value}
              data-testid="segment-split-row"
              data-value={s.value}
              data-visitors={s.visitors}
              data-last={s.last}
              className="py-1 text-base pointer-fine:text-sm"
            >
              <span className="flex items-baseline justify-between gap-3">
                <span className="min-w-0 break-words font-mono">{s.value}</span>
                <span className="shrink-0 whitespace-nowrap tabular-nums">
                  <b>{count(s.visitors)}</b>
                  {last && (
                    <small className="ml-1.5 text-muted-foreground">
                      → {last} {count(s.last)} ({pct(s.last, s.visitors)})
                    </small>
                  )}
                </span>
              </span>
              <span className="mt-1 block h-1.5 overflow-hidden rounded bg-secondary">
                <span className="block h-full rounded" style={{ width: `${of ? Math.max(1, (s.visitors / of) * 100) : 0}%`, background: color, opacity: 0.75 }} />
              </span>
            </li>
          ))}
        </ul>
      )}
      {both && <p className="pt-1 text-sm text-muted-foreground">A visitor with two values counts under both.</p>}
    </div>
  );
}

function Row({
  testId,
  label,
  badge,
  n,
  of,
  share,
  color,
  barColor,
  sub,
  expanded,
  onTap,
}: {
  testId: string;
  label: string;
  badge?: string;
  n: number | undefined;
  of: number | undefined;
  share: string | null;
  color: string;
  barColor: string;
  sub: string | null;
  expanded?: boolean;
  onTap?: () => void;
}) {
  const w = n !== undefined && of ? Math.max(0.6, (n / of) * 100) : 0;
  const inner = (
    <>
      <span className="flex items-baseline justify-between gap-3">
        <span className="flex min-w-0 items-baseline gap-2">
          {badge && (
            <span
              className="inline-flex h-5 w-5 shrink-0 items-center justify-center rounded-full text-xs font-semibold text-white"
              style={{ background: color }}
            >
              {badge}
            </span>
          )}
          <span data-testid={`${testId}-label`} className="min-w-0 break-words">
            {label}
          </span>
        </span>
        <span className="shrink-0 whitespace-nowrap font-semibold tabular-nums">
          <span data-testid={`${testId}-n`}>{n === undefined ? "…" : count(n)}</span>
          {share && <small className="ml-1.5 font-normal text-muted-foreground">{share}</small>}
        </span>
      </span>
      <span className="mt-1.5 block h-3 overflow-hidden rounded bg-secondary">
        <span className="block h-full rounded" style={{ width: `${w}%`, background: barColor, minWidth: n ? 3 : 0 }} />
      </span>
      {sub && (
        <span data-testid={`${testId}-sub`} className="mt-1 block text-sm text-muted-foreground">
          {sub}
        </span>
      )}
    </>
  );
  if (!onTap) {
    return (
      <div data-testid={testId} className="border-b border-border py-2 text-base pointer-fine:text-sm">
        {inner}
      </div>
    );
  }
  return (
    <button
      type="button"
      data-testid={testId}
      aria-expanded={expanded}
      onClick={onTap}
      className={cn(
        "block w-full border-b border-border py-2 text-left text-base focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:text-sm",
        expanded && "bg-secondary/40",
      )}
    >
      {inner}
    </button>
  );
}

function WhenChip({
  seg,
  seq,
  open,
  color,
  onToggle,
}: {
  seg: EventSegment;
  seq: EventCondition | undefined;
  open: boolean;
  color: string;
  onToggle: () => void;
}) {
  const w = seq ? seqWhenOf(seq) : withinOf(seg.within);
  const set = seq ? Boolean(seq.window || seq.scope) : Boolean(seg.within);
  return (
    <button
      type="button"
      data-testid="segment-when"
      aria-expanded={open}
      aria-label={`When: ${w.label}`}
      onClick={onToggle}
      className={cn(chip, "min-w-0", !set && "border-dashed border-border text-muted-foreground")}
      style={!set ? undefined : open ? { borderColor: color, background: color, color: "#fff" } : { borderColor: `${color}80`, background: `${color}1f` }}
    >
      <Clock className="h-4 w-4 shrink-0" aria-hidden />
      <span className="truncate">{w.chip}</span>
    </button>
  );
}

function WhenOptions({
  seg,
  seqAt,
  sessions,
  onChange,
}: {
  seg: EventSegment;
  seqAt: number;
  sessions: boolean;
  onChange: (s: EventSegment) => void;
}) {
  if (seqAt >= 0) {
    const c = seg.conditions[seqAt];
    const cur = seqWhenOf(c);
    return (
      <div data-testid="segment-when-options" role="radiogroup" aria-label="When" className="grid gap-2 sm:grid-cols-2">
        {SEQ_WHEN.filter((w) => sessions || w.scope !== "session").map((w) => (
          <Button
            key={w.testId}
            role="radio"
            aria-checked={w === cur}
            data-testid={`segment-when-${w.testId}`}
            variant={w === cur ? "default" : "secondary"}
            className="min-h-11 justify-start pointer-fine:min-h-9"
            onClick={() => {
              const next: EventCondition = { ...c };
              delete next.window;
              delete next.scope;
              if (w.window) next.window = w.window;
              if (w.scope) next.scope = w.scope;
              onChange({ ...seg, conditions: seg.conditions.map((x, i) => (i === seqAt ? next : x)) });
            }}
          >
            {w.label}
          </Button>
        ))}
      </div>
    );
  }
  return (
    <div data-testid="segment-when-options" role="radiogroup" aria-label="When" className="grid gap-2 sm:grid-cols-2">
      {WITHIN.filter((w) => sessions || w.value !== "session").map((w) => (
        <Button
          key={w.value ?? "any"}
          role="radio"
          aria-checked={w.value === seg.within}
          data-testid={`segment-when-${w.value ?? "any"}`}
          variant={w.value === seg.within ? "default" : "secondary"}
          className="min-h-11 justify-start pointer-fine:min-h-9"
          onClick={() => {
            const next = { ...seg };
            if (w.value) next.within = w.value;
            else delete next.within;
            onChange(next);
          }}
        >
          {w.label}
        </Button>
      ))}
      {!sessions && (
        <p className="text-sm text-muted-foreground sm:col-span-2">This table has no session column, so the same session cannot be chosen.</p>
      )}
    </div>
  );
}
