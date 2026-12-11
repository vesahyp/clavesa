/**
 * The conditions of a segment as narrowing steps (ADR-038 slice 4): the
 * rows of the step column, and the switch between plain conditions (AND)
 * and steps in order (one sequence condition, last).
 */

import { filtersOf } from "@/components/segments/describe";
import type { EventCondition, EventSegment, SeqStep } from "@/lib/queries";

/** The most steps in order (the server's MaxSeqSteps). */
export const MAX_SEQ_STEPS = 3;

/** One row of the column: a condition, or one step of the sequence. */
export interface StepRow {
  cond: number;
  /** The step of the sequence, when the row is one. */
  step?: number;
}

/** The rows in the order the server answers them: a sequence gives one per step. */
export function stepRows(seg: EventSegment): StepRow[] {
  const out: StepRow[] = [];
  seg.conditions.forEach((c, i) => {
    if (c.kind === "sequence") (c.steps ?? []).forEach((_, k) => out.push({ cond: i, step: k }));
    else out.push({ cond: i });
  });
  return out;
}

/** The index of the sequence condition, or -1. */
export function sequenceIndex(seg: EventSegment): number {
  return seg.conditions.findIndex((c) => c.kind === "sequence");
}

export function isOrdered(seg: EventSegment): boolean {
  return sequenceIndex(seg) >= 0;
}

/** A page read or an event can be a step; a NOT condition cannot. */
function stepOf(c: EventCondition): SeqStep | null {
  if (c.not) return null;
  if (c.kind === "pages") return { kind: "pages", ...(c.pattern ? { pattern: c.pattern } : {}) };
  if (c.kind === "event" && c.name) {
    const props = filtersOf(c);
    return { kind: "event", name: c.name, ...(props.length ? { props } : {}), ...(c.split ? { split: c.split } : {}) };
  }
  return null;
}

export function conditionOf(s: SeqStep): EventCondition {
  if (s.kind === "pages") return { kind: "pages", n: 1, pattern: s.pattern ?? "" };
  const props = filtersOf(s);
  return { kind: "event", n: 1, name: s.name, ...(props.length ? { props } : {}), ...(s.split ? { split: s.split } : {}) };
}

/** How many conditions would become steps. */
export function stepCount(seg: EventSegment): number {
  return seg.conditions.filter((c) => stepOf(c) !== null).length;
}

/**
 * Steps in order: the page and event conditions, in their order, become
 * one sequence, last; the others stay plain conditions before it. The
 * When of the segment carries over: the same session, or the window (now
 * from step 1). "At least N" of a page or event becomes one.
 */
export function toOrdered(seg: EventSegment): EventSegment {
  const steps: SeqStep[] = [];
  const rest: EventCondition[] = [];
  for (const c of seg.conditions) {
    const s = stepOf(c);
    if (s) steps.push(s);
    else rest.push(c);
  }
  const sq: EventCondition = { kind: "sequence", steps };
  if (seg.within === "session") sq.scope = "session";
  else if (seg.within) sq.window = seg.within;
  return { match: "all", conditions: [...rest, sq] };
}

/** Back to plain conditions: each step a condition, the same session kept. */
export function toPlain(seg: EventSegment): EventSegment {
  const out: EventCondition[] = [];
  let within: EventSegment["within"];
  for (const c of seg.conditions) {
    if (c.kind !== "sequence") {
      out.push(c);
      continue;
    }
    for (const s of c.steps ?? []) out.push(conditionOf(s));
    if (c.scope === "session") within = "session";
    else if (c.window && c.window !== "1h") within = c.window;
  }
  const next: EventSegment = { match: seg.match, conditions: out };
  if (within) next.within = within;
  return next;
}

/** The segment with one step of its sequence replaced, or removed (null). */
export function setStep(seg: EventSegment, cond: number, step: number, s: SeqStep | null): EventSegment {
  const c = seg.conditions[cond];
  const steps = [...(c.steps ?? [])];
  if (s) steps[step] = s;
  else steps.splice(step, 1);
  const next = { ...seg, conditions: seg.conditions.map((x, i) => (i === cond ? { ...c, steps } : x)) };
  // One step left is no order: it becomes a plain condition.
  return steps.length < 2 ? toPlain(next) : next;
}

/** The segment with a step added at the end of its sequence. */
export function addStep(seg: EventSegment, s: SeqStep): EventSegment {
  const i = sequenceIndex(seg);
  if (i < 0) return seg;
  const c = seg.conditions[i];
  return { ...seg, conditions: seg.conditions.map((x, j) => (j === i ? { ...c, steps: [...(c.steps ?? []), s] } : x)) };
}

/** One split per segment: every split but the one of row (cond, step) removed. */
export function onlySplit(seg: EventSegment, cond: number, step?: number): EventSegment {
  const drop = <T extends { split?: string }>(x: T): T => {
    if (!x.split) return x;
    const y = { ...x };
    delete y.split;
    return y;
  };
  return {
    ...seg,
    conditions: seg.conditions.map((c, i) => {
      if (c.kind === "sequence") return { ...c, steps: (c.steps ?? []).map((s, k) => (i === cond && k === step ? s : drop(s))) };
      return i === cond && step === undefined ? c : drop(c);
    }),
  };
}
