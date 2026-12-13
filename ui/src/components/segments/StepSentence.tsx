/**
 * StepSentence — one step of a sequence as a plain sentence with tappable
 * values: "Read a page on /auto/*", "Did email_click". The first pill
 * switches between a page and an event.
 */

import { X } from "lucide-react";

import { eventGroups, options, Pill } from "@/components/segments/ConditionSentence";
import { filtersOf } from "@/components/segments/describe";
import { SplitBy, WhereFilters } from "@/components/segments/WhereFilters";
import type { EventQueryResponse, SeqStep } from "@/lib/queries";

export function StepSentence({
  step,
  choices,
  onChange,
  onRemove,
}: {
  step: SeqStep;
  choices: EventQueryResponse["choices"] | undefined;
  onChange: (s: SeqStep) => void;
  onRemove: () => void;
}) {
  const c = choices ?? { sources: [], pages: [], events: [], countries: [], devices: [], languages: [], plans: [] };
  const pat = step.pattern ?? "";
  const name = step.name ?? "";
  return (
    <div data-testid="segment-condition" className="flex items-start gap-2 rounded-lg border border-border bg-card py-2 pl-3 pr-1">
      <div className="flex min-w-0 flex-1 flex-wrap items-center gap-x-2 gap-y-1.5 py-0.5 text-base pointer-fine:text-sm">
        <Pill
          label="Step kind"
          value={step.kind}
          onChange={(k) =>
            onChange(k === "pages" ? { kind: "pages", ...(c.pages[0] ? { pattern: c.pages[0].value } : {}) } : { kind: "event", name: c.events[0]?.value ?? "" })
          }
        >
          <option value="pages">Read a page</option>
          {(c.events.length > 0 || step.kind === "event") && <option value="event">Did</option>}
        </Pill>
        {step.kind === "pages" ? (
          <Pill label="Which pages" value={pat} mono={pat !== ""} onChange={(x) => onChange({ kind: "pages", ...(x ? { pattern: x } : {}) })}>
            <option value="">of any kind</option>
            {options(c.pages, pat || undefined).map((o) => (
              <option key={o.value} value={o.value}>
                on {o.value}
              </option>
            ))}
          </Pill>
        ) : (
          <Pill label="Event" value={name} mono onChange={(x) => onChange({ kind: "event", name: x })}>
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
        )}
        {step.kind === "event" && (
          <WhereFilters
            filters={filtersOf(step)}
            keys={c.events.find((e) => e.value === name)?.props ?? {}}
            onChange={(props) => onChange({ ...step, prop: undefined, values: undefined, props: props.length ? props : undefined })}
          />
        )}
        {step.kind === "event" && (
          <SplitBy
            value={step.split}
            keys={c.events.find((e) => e.value === name)?.props ?? {}}
            onChange={(split) => onChange({ ...step, split })}
          />
        )}
      </div>
      <button
        type="button"
        aria-label="Remove step"
        onClick={onRemove}
        className="inline-flex h-10 w-10 shrink-0 items-center justify-center rounded-md text-muted-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:h-8 pointer-fine:w-8 pointer-fine:hover:bg-secondary"
      >
        <X className="h-4 w-4" />
      </button>
    </div>
  );
}
