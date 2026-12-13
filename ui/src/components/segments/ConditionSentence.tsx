/**
 * ConditionSentence — one condition of a segment as one plain sentence
 * (ADR-038): "Came from Google", "Read at least 3 pages on /auto/*",
 * "Did email_click at least 1 time", "Device is mobile". Each value is a
 * tappable pill: a native select, so the phone shows its own picker.
 */

import { X } from "lucide-react";

import { filtersOf } from "@/components/segments/describe";
import { SplitBy, WhereFilters } from "@/components/segments/WhereFilters";
import type { AttrField, EventChoice, EventCondition, EventQueryResponse } from "@/lib/queries";
import { cn } from "@/lib/utils";

type Choices = EventQueryResponse["choices"];

export const KINDS: { kind: Exclude<EventCondition["kind"], "sequence">; label: string }[] = [
  { kind: "came_from", label: "Came from" },
  { kind: "pages", label: "Read pages" },
  { kind: "event", label: "Did an event" },
  { kind: "attr", label: "Device, country or language" },
  { kind: "signed_in", label: "Signed in" },
];

/** The label of a kind: the attr kind adds "plan" when the data has plans. */
export function kindLabel(k: { kind: EventCondition["kind"]; label: string }, c: Choices | undefined): string {
  return k.kind === "attr" && (c?.plans.length ?? 0) > 0 ? "Device, country, language or plan" : k.label;
}

const COUNTS = [1, 2, 3, 4, 5, 6, 8, 10, 15, 20];

/** Whether the data has a value for a kind: a kind without one is not offered. */
export function kindAvailable(kind: EventCondition["kind"], c: Choices | undefined, people = false): boolean {
  if (!c) return false;
  if (kind === "signed_in") return people;
  if (kind === "event") return c.events.length > 0;
  if (kind === "attr") return c.devices.length > 0 || c.countries.length > 0 || c.languages.length > 0 || c.plans.length > 0;
  return true;
}

/** A new condition of a kind, with the most common value, so it counts at once. */
export function newCondition(kind: Exclude<EventCondition["kind"], "sequence">, c: Choices | undefined): EventCondition {
  switch (kind) {
    case "came_from":
      return { kind, values: [c?.sources.find((s) => s.value !== "Direct")?.value ?? c?.sources[0]?.value ?? "Direct"] };
    case "pages":
      return { kind, n: 3, pattern: "" };
    case "event":
      return { kind, n: 1, name: c?.events[0]?.value ?? "" };
    case "signed_in":
      return { kind };
    case "attr":
      if (!c?.devices.length && c?.countries.length) return { kind, field: "country", values: [c.countries[0].value] };
      if (!c?.devices.length && c?.languages.length) return { kind, field: "language", values: [c.languages[0].value] };
      return { kind, field: "device", values: [c?.devices.find((d) => d.value === "mobile")?.value ?? c?.devices[0]?.value ?? "mobile"] };
  }
}

/** The label of each built-in visitor property. */
export const ATTR_LABEL: Record<AttrField, string> = { device: "Device", country: "Country", language: "Browser language", plan: "Plan" };

/** The values the data has for a built-in visitor property. */
function attrList(c: Choices, f: AttrField): EventChoice[] {
  return f === "country" ? c.countries : f === "language" ? c.languages : f === "plan" ? c.plans : c.devices;
}

/** Events as the pill lists them: the 20 most used, then the rest A to Z. */
export function eventGroups(list: EventChoice[]): { label: string; list: EventChoice[] }[] {
  const most = list.slice(0, 20);
  const rest = list.slice(20).sort((x, y) => x.value.localeCompare(y.value));
  return rest.length ? [{ label: "Most used", list: most }, { label: "All others, A to Z", list: rest }] : [{ label: "Events", list: most }];
}

/** The options of a pill: the choices, and the current value when it is not among them. */
export function options(list: EventChoice[], current: string | undefined): EventChoice[] {
  if (!current || list.some((c) => c.value === current)) return list;
  return [{ value: current, visitors: 0 }, ...list];
}

export function Pill({
  label,
  value,
  onChange,
  children,
  mono,
}: {
  label: string;
  value: string;
  onChange: (v: string) => void;
  children: React.ReactNode;
  mono?: boolean;
}) {
  return (
    <select
      aria-label={label}
      value={value}
      onChange={(e) => onChange(e.target.value)}
      className={cn(
        "h-10 max-w-full cursor-pointer appearance-none rounded-full border border-primary/50 bg-primary/10 px-3 text-base text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:h-8 pointer-fine:text-sm",
        mono && "font-mono",
      )}
    >
      {children}
    </select>
  );
}

export function ConditionSentence({
  cond,
  choices,
  onChange,
  onRemove,
}: {
  cond: EventCondition;
  choices: Choices | undefined;
  onChange: (c: EventCondition) => void;
  onRemove: () => void;
}) {
  const c = choices ?? { sources: [], pages: [], events: [], countries: [], devices: [], languages: [], plans: [] };
  let body: React.ReactNode = null;

  if (cond.kind === "came_from") {
    const v = cond.values?.[0] ?? "";
    body = (
      <>
        <span>Came from</span>
        <Pill label="Source" value={v} onChange={(x) => onChange({ ...cond, values: [x] })}>
          {options(c.sources, v).map((o) => (
            <option key={o.value} value={o.value}>
              {o.value}
            </option>
          ))}
        </Pill>
      </>
    );
  } else if (cond.kind === "pages") {
    const pat = cond.pattern ?? "";
    body = (
      <>
        <span>Read at least</span>
        <Pill label="Pages" value={String(cond.n ?? 1)} onChange={(x) => onChange({ ...cond, n: Number(x) })}>
          {COUNTS.map((n) => (
            <option key={n} value={n}>
              {n}
            </option>
          ))}
        </Pill>
        <span>{(cond.n ?? 1) === 1 ? "page" : "pages"}</span>
        <Pill label="Which pages" value={pat} onChange={(x) => onChange({ ...cond, pattern: x })} mono={pat !== ""}>
          <option value="">of any kind</option>
          {options(c.pages, pat || undefined).map((o) => (
            <option key={o.value} value={o.value}>
              on {o.value}
            </option>
          ))}
        </Pill>
      </>
    );
  } else if (cond.kind === "event") {
    const name = cond.name ?? "";
    const ev = c.events.find((e) => e.value === name);
    body = (
      <>
        <span>Did</span>
        <Pill label="Event" value={name} mono onChange={(x) => onChange({ ...cond, name: x, prop: undefined, values: undefined, props: undefined, split: undefined })}>
          {eventGroups(options(c.events, name)).map((g) => (
            <optgroup key={g.label} label={g.label}>
              {g.list.map((o) => (
                <option key={o.value} value={o.value}>
                  {o.value}
                </option>
              ))}
            </optgroup>
          ))}
        </Pill>
        <span>at least</span>
        <Pill label="Times" value={String(cond.n ?? 1)} onChange={(x) => onChange({ ...cond, n: Number(x) })}>
          {COUNTS.map((n) => (
            <option key={n} value={n}>
              {n}
            </option>
          ))}
        </Pill>
        <span>{(cond.n ?? 1) === 1 ? "time" : "times"}</span>
        <WhereFilters
          filters={filtersOf(cond)}
          keys={ev?.props ?? {}}
          onChange={(props) => onChange({ ...cond, prop: undefined, values: undefined, props: props.length ? props : undefined })}
        />
        <SplitBy value={cond.split} keys={ev?.props ?? {}} onChange={(split) => onChange({ ...cond, split })} />
      </>
    );
  } else if (cond.kind === "signed_in") {
    const times = cond.n ?? 1;
    body = (
      <span data-testid="condition-signed-in" className="contents">
        <button
          type="button"
          data-testid="signed-in-not"
          aria-pressed={Boolean(cond.not)}
          aria-label="Signed in or not signed in: tap to switch"
          onClick={() => onChange({ ...cond, not: cond.not ? undefined : true, n: undefined })}
          className="h-10 rounded-full border border-primary/50 bg-primary/10 px-3 text-base text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:h-8 pointer-fine:text-sm"
        >
          {cond.not ? "Not signed in" : "Signed in"}
        </button>
        {!cond.not && (
          <>
            <span>at least</span>
            <Pill label="Times" value={String(times)} onChange={(x) => onChange({ ...cond, n: Number(x) })}>
              {COUNTS.map((n) => (
                <option key={n} value={n}>
                  {n}
                </option>
              ))}
            </Pill>
            <span>{times === 1 ? "time" : "times"}</span>
          </>
        )}
      </span>
    );
  } else if (cond.kind === "attr") {
    const field = cond.field ?? "device";
    const list = attrList(c, field);
    const v = cond.values?.[0] ?? "";
    body = (
      <>
        <Pill
          label="Device, country, language or plan"
          value={field}
          onChange={(x) => {
            const f = x as AttrField;
            const first = attrList(c, f)[0]?.value ?? "";
            onChange({ ...cond, field: f, values: [first] });
          }}
        >
          {(c.devices.length > 0 || field === "device") && <option value="device">Device</option>}
          {(c.countries.length > 0 || field === "country") && <option value="country">Country</option>}
          {(c.languages.length > 0 || field === "language") && <option value="language">Browser language</option>}
          {(c.plans.length > 0 || field === "plan") && <option value="plan">Plan</option>}
        </Pill>
        <span>is</span>
        <Pill label={ATTR_LABEL[field]} value={v} onChange={(x) => onChange({ ...cond, values: [x] })}>
          {options(list, v).map((o) => (
            <option key={o.value} value={o.value}>
              {o.value}
            </option>
          ))}
        </Pill>
      </>
    );
  }

  return (
    <div data-testid="segment-condition" className="flex items-start gap-2 rounded-lg border border-border bg-card py-2 pl-3 pr-1">
      <div className="flex min-w-0 flex-1 flex-wrap items-center gap-x-2 gap-y-1.5 py-0.5 text-base pointer-fine:text-sm">{body}</div>
      <button
        type="button"
        aria-label="Remove condition"
        onClick={onRemove}
        className="inline-flex h-10 w-10 shrink-0 items-center justify-center rounded-md text-muted-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:h-8 pointer-fine:w-8 pointer-fine:hover:bg-secondary"
      >
        <X className="h-4 w-4" />
      </button>
    </div>
  );
}
