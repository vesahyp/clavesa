/**
 * ConditionChips — the conditions of a segment as compact chips, phone
 * first. Tap a chip to edit it (its sentence with pills opens under the
 * chips, with Remove and Done); "Add condition" offers the kinds and opens
 * the new condition at once. Between chips, "and"/"or" switches the match.
 * The When chip scopes the conditions: any time, the same session (only
 * when the source has a session column), or a window after the first
 * visit.
 */

import { useState } from "react";
import { Clock, Plus } from "lucide-react";

import { ConditionSentence, KINDS, kindAvailable, kindLabel, newCondition } from "@/components/segments/ConditionSentence";
import { conditionChip, WITHIN, withinOf } from "@/components/segments/describe";
import { Button } from "@/components/ui/button";
import type { EventCondition, EventQueryResponse, EventSegment } from "@/lib/queries";
import { cn } from "@/lib/utils";

const chip =
  "inline-flex h-10 max-w-full items-center gap-1 rounded-full border px-3 text-base focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:h-8 pointer-fine:text-sm";

export function ConditionChips({
  label,
  color,
  seg,
  onChange,
  choices,
  sessions = true,
  people = false,
  testId,
}: {
  label?: string;
  color: string;
  seg: EventSegment;
  onChange: (s: EventSegment) => void;
  choices: EventQueryResponse["choices"] | undefined;
  /** The source has a session column. */
  sessions?: boolean;
  /** The source can count people: "Signed in" is offered. */
  people?: boolean;
  testId: string;
}) {
  // The condition open for editing, "kinds" while adding, "when" for the scope.
  const [open, setOpen] = useState<number | "kinds" | "when" | null>(null);
  const when = withinOf(seg.within);
  const scopes = WITHIN.filter((w) => sessions || w.value !== "session");
  const set = (conditions: EventCondition[]) => onChange({ ...seg, conditions });
  const editing = typeof open === "number" ? seg.conditions[open] : undefined;

  return (
    <section data-testid={testId} aria-label={label ? `Segment ${label}` : "Conditions"} className="space-y-2">
      {label && (
        <h2 className="text-sm font-semibold" style={{ color }}>
          Segment {label}
        </h2>
      )}
      <div className="flex flex-wrap items-center gap-x-1.5 gap-y-2">
        {seg.conditions.map((c, i) => (
          <span key={i} className="contents">
            {i > 0 && (
              <button
                type="button"
                data-testid="segment-join"
                aria-label={`${seg.match === "all" ? "and" : "or"}: tap to match ${seg.match === "all" ? "any" : "all"} conditions`}
                onClick={() => onChange({ ...seg, match: seg.match === "all" ? "any" : "all" })}
                className="h-10 px-1 text-sm text-muted-foreground underline underline-offset-4 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:h-8"
              >
                {seg.match === "all" ? "and" : "or"}
              </button>
            )}
            <button
              type="button"
              data-testid="segment-chip"
              aria-expanded={open === i}
              onClick={() => setOpen(open === i ? null : i)}
              className={cn(chip, "min-w-0 text-foreground")}
              style={
                open === i
                  ? { borderColor: color, background: color, color: "#fff" }
                  : { borderColor: `${color}80`, background: `${color}1f` }
              }
            >
              <span className="truncate">{conditionChip(c)}</span>
            </button>
          </span>
        ))}
        {seg.conditions.length > 0 && (
          <button
            type="button"
            data-testid="segment-when"
            aria-expanded={open === "when"}
            aria-label={`When: ${when.label}`}
            onClick={() => setOpen(open === "when" ? null : "when")}
            className={cn(chip, "min-w-0", !seg.within && "border-dashed border-border text-muted-foreground")}
            style={
              !seg.within
                ? undefined
                : open === "when"
                  ? { borderColor: color, background: color, color: "#fff" }
                  : { borderColor: `${color}80`, background: `${color}1f` }
            }
          >
            <Clock className="h-4 w-4 shrink-0" aria-hidden />
            <span className="truncate">{when.chip}</span>
          </button>
        )}
        <button
          type="button"
          data-testid="segment-add-condition"
          disabled={!choices}
          aria-expanded={open === "kinds"}
          onClick={() => setOpen(open === "kinds" ? null : "kinds")}
          className={cn(
            chip,
            "disabled:opacity-50",
            seg.conditions.length === 0
              ? "border-primary bg-primary text-primary-foreground"
              : "border-dashed border-border text-primary",
          )}
        >
          <Plus className="h-4 w-4" aria-hidden /> Add condition
        </button>
      </div>

      {open === "kinds" && (
        <div data-testid="segment-kinds" className="grid grid-cols-2 gap-2">
          {KINDS.filter((k) => kindAvailable(k.kind, choices, people)).map((k) => (
            <Button
              key={k.kind}
              variant="secondary"
              className="min-h-11 justify-start pointer-fine:min-h-9"
              onClick={() => {
                set([...seg.conditions, newCondition(k.kind, choices)]);
                setOpen(seg.conditions.length);
              }}
            >
              {kindLabel(k, choices)}
            </Button>
          ))}
        </div>
      )}

      {open === "when" && (
        <div data-testid="segment-when-options" role="radiogroup" aria-label="When" className="grid gap-2 sm:grid-cols-2">
          {scopes.map((w) => (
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
                setOpen(null);
              }}
            >
              {w.label}
            </Button>
          ))}
          {!sessions && (
            <p className="text-sm text-muted-foreground sm:col-span-2">
              This table has no session column, so the same session cannot be chosen.
            </p>
          )}
        </div>
      )}

      {editing && typeof open === "number" && (
        <div data-testid="segment-chip-editor" className="space-y-2">
          <ConditionSentence
            cond={editing}
            choices={choices}
            onChange={(x) => set(seg.conditions.map((y, j) => (j === open ? x : y)))}
            onRemove={() => {
              set(seg.conditions.filter((_, j) => j !== open));
              setOpen(null);
            }}
          />
          <Button variant="secondary" className="min-h-11 pointer-fine:min-h-9" data-testid="segment-chip-done" onClick={() => setOpen(null)}>
            Done
          </Button>
        </div>
      )}
    </section>
  );
}
