/**
 * WhereFilters — the "where" filters of an event condition or an event
 * step (ADR-038, mockup B): a chip per filter ("name is signin") and
 * "+ where", which opens a small form: the property, the operator and the
 * values. For "is one of" and "is not one of" the values are picked from
 * a list with the visitors of each; the other operators take text.
 */

import { useState } from "react";
import { Plus, X } from "lucide-react";

import { filterPhrase, PROP_OPS, propOp } from "@/components/segments/describe";
import { Button } from "@/components/ui/button";
import type { EventChoice, PropFilter, PropOp } from "@/lib/queries";
import { cn } from "@/lib/utils";

const count = (n: number) => n.toLocaleString("en-US");

const chip =
  "inline-flex h-10 max-w-full items-center gap-1 rounded-full border px-3 text-base focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:h-8 pointer-fine:text-sm";

const field =
  "h-11 w-full rounded-md border border-input bg-background px-2 text-base focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:h-9 pointer-fine:text-sm";

export function WhereFilters({
  filters,
  keys,
  onChange,
}: {
  filters: PropFilter[];
  /** The event's property keys with their values and visitors. */
  keys: Record<string, EventChoice[]>;
  onChange: (f: PropFilter[]) => void;
}) {
  // The filter open in the form: its index, "new", or none.
  const [editing, setEditing] = useState<number | "new" | null>(null);
  const keyList = Object.keys(keys);
  if (keyList.length === 0 && filters.length === 0) return null;

  return (
    <div data-testid="segment-where" className="flex w-full flex-wrap items-center gap-2">
      {filters.map((f, i) => (
        <span key={i} className={cn(chip, "border-primary/50 bg-primary/10 pr-1")}>
          <button
            type="button"
            data-testid="segment-where-chip"
            onClick={() => setEditing(editing === i ? null : i)}
            className="min-w-0 truncate focus-visible:outline-none"
          >
            where {filterPhrase(f)}
          </button>
          <button
            type="button"
            aria-label={`Remove where ${filterPhrase(f)}`}
            data-testid="segment-where-remove"
            onClick={() => {
              onChange(filters.filter((_, j) => j !== i));
              setEditing(null);
            }}
            className="inline-flex h-8 w-8 shrink-0 items-center justify-center rounded-full text-muted-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:h-6 pointer-fine:w-6"
          >
            <X className="h-3.5 w-3.5" />
          </button>
        </span>
      ))}
      {editing === null && keyList.length > 0 && (
        <button type="button" data-testid="segment-where-add" onClick={() => setEditing("new")} className={cn(chip, "border-dashed border-border text-primary")}>
          <Plus className="h-4 w-4" aria-hidden /> where
        </button>
      )}
      {editing !== null && (
        <FilterForm
          key={String(editing)}
          start={editing === "new" ? undefined : filters[editing]}
          keys={keys}
          onCancel={() => setEditing(null)}
          onSave={(f) => {
            onChange(editing === "new" ? [...filters, f] : filters.map((x, j) => (j === editing ? f : x)));
            setEditing(null);
          }}
        />
      )}
    </div>
  );
}

function FilterForm({
  start,
  keys,
  onSave,
  onCancel,
}: {
  start: PropFilter | undefined;
  keys: Record<string, EventChoice[]>;
  onSave: (f: PropFilter) => void;
  onCancel: () => void;
}) {
  const keyList = Object.keys(keys);
  const [key, setKey] = useState(start?.key ?? keyList[0] ?? "");
  const [op, setOp] = useState<PropOp>(start?.op ?? "is");
  const [picked, setPicked] = useState<string[]>(propOp(start?.op ?? "is").needs === "list" ? (start?.values ?? []) : []);
  const [text, setText] = useState(propOp(start?.op ?? "is").needs === "list" ? "" : (start?.values?.[0] ?? ""));
  const needs = propOp(op).needs;
  // The values of the key, with any picked value the list does not hold.
  const list = keys[key] ?? [];
  const values = [...list, ...picked.filter((v) => !list.some((c) => c.value === v)).map((value) => ({ value, visitors: 0 }))];

  let regexError = "";
  if (needs === "regex" && text) {
    try {
      new RegExp(text);
    } catch {
      regexError = "Not a valid regular expression.";
    }
  }
  const ready = key !== "" && (needs === "none" || (needs === "list" ? picked.length > 0 : text !== "" && !regexError));
  const save = () => {
    if (!ready) return;
    const f: PropFilter = { key, op };
    if (needs === "list") f.values = picked;
    else if (needs !== "none") f.values = [text];
    onSave(f);
  };

  return (
    <div data-testid="segment-where-form" className="w-full space-y-2 rounded-lg border border-border bg-background p-2">
      <div className="grid grid-cols-2 gap-2">
        <label className="block text-sm text-muted-foreground">
          Property
          {keyList.length > 0 ? (
            <select
              data-testid="segment-where-key"
              value={key}
              onChange={(e) => {
                setKey(e.target.value);
                setPicked([]);
              }}
              className={cn(field, "mt-1 font-mono text-foreground")}
            >
              {(keyList.includes(key) ? keyList : [key, ...keyList]).map((k) => (
                <option key={k} value={k}>
                  {k}
                </option>
              ))}
            </select>
          ) : (
            <input data-testid="segment-where-key" value={key} onChange={(e) => setKey(e.target.value)} className={cn(field, "mt-1 font-mono text-foreground")} />
          )}
        </label>
        <label className="block text-sm text-muted-foreground">
          Operator
          <select
            data-testid="segment-where-op"
            value={op}
            onChange={(e) => setOp(e.target.value as PropOp)}
            className={cn(field, "mt-1 text-foreground")}
          >
            {PROP_OPS.map((o) => (
              <option key={o.op} value={o.op}>
                {o.label}
              </option>
            ))}
          </select>
        </label>
      </div>
      {needs === "list" && (
        <ul data-testid="segment-where-values" className="max-h-64 overflow-y-auto overscroll-contain">
          {values.length === 0 && <li className="py-2 text-sm text-muted-foreground">No values of {key} in this range.</li>}
          {values.map((v) => {
            const on = picked.includes(v.value);
            const top = values[0]?.visitors || 1;
            return (
              <li key={v.value}>
                <button
                  type="button"
                  data-testid="segment-where-value"
                  data-value={v.value}
                  aria-pressed={on}
                  onClick={() => setPicked(on ? picked.filter((x) => x !== v.value) : [...picked, v.value])}
                  className={cn(
                    "block w-full border-b border-border py-2 text-left text-base focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:text-sm",
                    on && "bg-primary/10",
                  )}
                >
                  <span className="flex items-baseline justify-between gap-3">
                    <span className="flex min-w-0 items-baseline gap-2">
                      <span
                        aria-hidden
                        className={cn("inline-block h-4 w-4 shrink-0 translate-y-0.5 rounded border", on ? "border-primary bg-primary" : "border-border")}
                      />
                      <span className="min-w-0 break-words font-mono">{v.value}</span>
                    </span>
                    <span className="shrink-0 tabular-nums text-muted-foreground">{v.visitors ? count(v.visitors) : ""}</span>
                  </span>
                  <span className="ml-6 mt-1 block h-1 overflow-hidden rounded bg-secondary">
                    <span className="block h-full rounded bg-primary" style={{ width: `${Math.min(100, (v.visitors / top) * 100)}%` }} />
                  </span>
                </button>
              </li>
            );
          })}
        </ul>
      )}
      {(needs === "text" || needs === "regex") && (
        <label className="block text-sm text-muted-foreground">
          {needs === "regex" ? "Regular expression" : "Text"}
          <input
            data-testid="segment-where-text"
            value={text}
            onChange={(e) => setText(e.target.value)}
            onKeyDown={(e) => e.key === "Enter" && save()}
            placeholder={needs === "regex" ? "^map" : ""}
            className={cn(field, "mt-1 font-mono text-foreground")}
          />
          {regexError && <span className="mt-1 block text-destructive">{regexError}</span>}
        </label>
      )}
      <div className="flex gap-2">
        <Button data-testid="segment-where-save" disabled={!ready} onClick={save} className="min-h-11 pointer-fine:min-h-9">
          {start ? "Save" : "Add"}
        </Button>
        <Button variant="secondary" onClick={onCancel} className="min-h-11 pointer-fine:min-h-9">
          Cancel
        </Button>
      </div>
    </div>
  );
}

/** "Split by": a property key whose values split the step's row (mockup C), or none. */
export function SplitBy({
  value,
  keys,
  onChange,
}: {
  value: string | undefined;
  keys: Record<string, EventChoice[]>;
  onChange: (k: string | undefined) => void;
}) {
  const list = Object.keys(keys);
  if (list.length === 0 && !value) return null;
  const all = value && !list.includes(value) ? [value, ...list] : list;
  return (
    <label className="flex w-full items-center gap-2 text-base pointer-fine:text-sm">
      <span className="text-muted-foreground">Split by</span>
      <select
        aria-label="Split by"
        data-testid="segment-split"
        value={value ?? ""}
        onChange={(e) => onChange(e.target.value || undefined)}
        className={cn(
          "h-10 max-w-full cursor-pointer appearance-none rounded-full border px-3 text-base focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:h-8 pointer-fine:text-sm",
          value ? "border-primary/50 bg-primary/10 font-mono" : "border-dashed border-border text-muted-foreground",
        )}
      >
        <option value="">no split</option>
        {all.map((k) => (
          <option key={k} value={k}>
            {k}
          </option>
        ))}
      </select>
    </label>
  );
}
