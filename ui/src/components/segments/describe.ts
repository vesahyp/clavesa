/**
 * The words for a segment: a short label for each condition chip, and
 * one plain sentence for the summary bar ("Visitors who came from Google
 * and read at least 3 pages on /auto/*").
 */

import type { EventCondition, EventSegment, EventWithin, PropFilter, PropOp, SeqStep, SeqWindow } from "@/lib/queries";

/** The operators of a where filter, in the words the page uses. */
export const PROP_OPS: { op: PropOp; label: string; needs: "list" | "text" | "regex" | "none" }[] = [
  { op: "is", label: "is one of", needs: "list" },
  { op: "is_not", label: "is not one of", needs: "list" },
  { op: "contains", label: "contains", needs: "text" },
  { op: "not_contains", label: "does not contain", needs: "text" },
  { op: "starts_with", label: "starts with", needs: "text" },
  { op: "matches", label: "matches regex", needs: "regex" },
  { op: "set", label: "is set", needs: "none" },
  { op: "not_set", label: "is not set", needs: "none" },
];

export const propOp = (op: PropOp) => PROP_OPS.find((o) => o.op === op) ?? PROP_OPS[0];

/** The where filters of an event condition or step; a filter saved as prop + values reads as "is one of". */
export function filtersOf(x: { prop?: string; values?: string[]; props?: PropFilter[] }): PropFilter[] {
  const old: PropFilter[] = x.prop && x.values?.length ? [{ key: x.prop, op: "is", values: x.values }] : [];
  return [...old, ...(x.props ?? [])];
}

/** One filter in words: "name is signin", "name is not map or paywall", "from is set". */
export function filterPhrase(f: PropFilter): string {
  const vs = f.values ?? [];
  switch (f.op) {
    case "is":
      return `${f.key} is ${vs.join(" or ")}`;
    case "is_not":
      return `${f.key} is not ${vs.join(" or ")}`;
    case "matches":
      return `${f.key} matches ${vs[0] ?? ""}`;
    case "set":
    case "not_set":
      return `${f.key} ${propOp(f.op).label}`;
    default:
      return `${f.key} ${propOp(f.op).label} ${vs.join(" or ")}`;
  }
}

/** The filters as one phrase: " where name is signin and from is set", or "". */
export function wherePhrase(fs: PropFilter[]): string {
  return fs.length ? ` where ${fs.map(filterPhrase).join(" and ")}` : "";
}

/** The scopes the When chip offers, in order. */
export const WITHIN: { value: EventWithin | undefined; label: string; chip: string; phrase: string }[] = [
  { value: undefined, label: "Any time", chip: "Any time", phrase: "" },
  { value: "session", label: "In the same session", chip: "Same session", phrase: "in the same session" },
  { value: "1d", label: "Within 1 day of the first visit", chip: "Within 1 day", phrase: "within 1 day of the first visit" },
  { value: "7d", label: "Within 7 days of the first visit", chip: "Within 7 days", phrase: "within 7 days of the first visit" },
  { value: "30d", label: "Within 30 days of the first visit", chip: "Within 30 days", phrase: "within 30 days of the first visit" },
];

export function withinOf(w: EventWithin | undefined) {
  return WITHIN.find((x) => x.value === w) ?? WITHIN[0];
}

const times = (n: number, one: string, many: string) => `${n} ${n === 1 ? one : many}`;

/** The When choices of steps in order: one session, or a window from the first step. */
export const SEQ_WHEN: { scope?: "session"; window?: SeqWindow; label: string; chip: string; phrase: string; testId: string }[] = [
  { label: "Any time", chip: "Any time", phrase: "", testId: "any" },
  { scope: "session", label: "In the same session", chip: "Same session", phrase: "in the same session", testId: "session" },
  { window: "1h", label: "Within 1 hour of step 1", chip: "Within 1 hour", phrase: "within 1 hour", testId: "1h" },
  { window: "1d", label: "Within 1 day of step 1", chip: "Within 1 day", phrase: "within 1 day", testId: "1d" },
  { window: "7d", label: "Within 7 days of step 1", chip: "Within 7 days", phrase: "within 7 days", testId: "7d" },
  { window: "30d", label: "Within 30 days of step 1", chip: "Within 30 days", phrase: "within 30 days", testId: "30d" },
];

export function seqWhenOf(c: EventCondition) {
  return SEQ_WHEN.find((w) => w.scope === c.scope && w.window === c.window) ?? SEQ_WHEN[0];
}

/** A step as a verb phrase, lower case: "read a page on /auto/*", "did email_click". */
export function stepPhrase(s: SeqStep): string {
  if (s.kind === "pages") return s.pattern ? `read a page on ${s.pattern}` : "read a page";
  return `did ${s.name || "an event"}${wherePhrase(filtersOf(s))}`;
}

/** Capital first letter. */
export const sentence = (t: string) => (t ? t[0].toUpperCase() + t.slice(1) : t);

/** The condition as a verb phrase, lower case: "came from Google". */
export function conditionPhrase(c: EventCondition): string {
  const n = Math.max(1, c.n ?? 1);
  const v = c.values?.[0] ?? "";
  switch (c.kind) {
    case "sequence": {
      const when = seqWhenOf(c).phrase;
      return `${(c.steps ?? []).map(stepPhrase).join(", then ")}${when ? `, ${when}` : ""}`;
    }
    case "came_from":
      return `came from ${v || "a source"}`;
    case "pages":
      if (n === 1) return c.pattern ? `read a page on ${c.pattern}` : "read a page";
      return `read at least ${times(n, "page", "pages")}${c.pattern ? ` on ${c.pattern}` : ""}`;
    case "event": {
      return `did ${c.name || "an event"}${n > 1 ? ` at least ${n} times` : ""}${wherePhrase(filtersOf(c))}`;
    }
    case "signed_in":
      if (c.not) return "did not sign in";
      return n > 1 ? `signed in at least ${n} times` : "signed in";
    case "attr":
      if (c.field === "plan") return `have plan ${v}`;
      if (c.field === "language") return `browse in ${v}`;
      return c.field === "country" ? `visited from ${v}` : `visited on ${v}`;
  }
  return "";
}

/** The chip's label: short, starts with a capital. */
export function conditionChip(c: EventCondition): string {
  const n = Math.max(1, c.n ?? 1);
  const v = c.values?.[0] ?? "";
  switch (c.kind) {
    case "sequence":
      return (c.steps ?? []).map((s) => (s.kind === "pages" ? s.pattern || "a page" : s.name || "an event")).join(" → ");
    case "came_from":
      return `From ${v || "a source"}`;
    case "pages":
      return `${n}+ ${n === 1 ? "page" : "pages"}${c.pattern ? ` on ${c.pattern}` : ""}`;
    case "event":
      return `${c.name || "An event"}${filtersOf(c)
        .map((f) => ` ${filterPhrase(f)}`)
        .join("")}${n > 1 ? ` ${n}+ times` : ""}`;
    case "signed_in":
      if (c.not) return "Not signed in";
      return n > 1 ? `Signed in ${n}+ times` : "Signed in";
    case "attr":
      return `${c.field === "country" ? "Country" : c.field === "language" ? "Language" : c.field === "plan" ? "Plan" : "Device"} ${v}`;
  }
  return "";
}

/** The word for what the page counts: "visitors", or "people" in scope people. */
export const whoWord = (people: boolean) => (people ? "people" : "visitors");

/** The segment as a noun phrase: "Visitors who came from Google and …". */
export function segmentSentence(s: EventSegment, people = false): string {
  const who = people ? "People" : "Visitors";
  if (s.conditions.length === 0) return `All ${who.toLowerCase()}`;
  const join = s.match === "any" ? " or " : " and ";
  const when = withinOf(s.within).phrase;
  return `${who} who ${s.conditions.map(conditionPhrase).join(join)}${when ? ` ${when}` : ""}`;
}

/** A candidate of the Add a step sheet, as a sentence. */
export function candidateLabel(c: { condition?: EventCondition; step?: SeqStep }): string {
  if (c.step) return sentence(stepPhrase(c.step));
  if (c.condition) return sentence(conditionPhrase(c.condition));
  return "";
}
