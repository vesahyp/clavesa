/**
 * Breakdown — what the visitors of a segment did, as bars: the top
 * landing pages, sources, events and browser languages (ADR-040), five
 * each with "Show more".
 */

import { useState } from "react";

import type { EventChoice, EventTop } from "@/lib/queries";

const count = (n: number) => n.toLocaleString("en-US");

export function Breakdown({ top, color, label }: { top: EventTop; color: string; label: string }) {
  return (
    <section data-testid="segments-breakdown" aria-label={label} className="space-y-4">
      <h2 className="text-sm font-semibold text-muted-foreground">{label}</h2>
      <Bars title="Landing pages" items={top.landing} color={color} testId="segments-top-landing" />
      <Bars title="Sources" items={top.sources} color={color} testId="segments-top-sources" />
      <Bars title="Events" items={top.events} color={color} testId="segments-top-events" />
      <Bars title="Browser languages" items={top.languages} color={color} testId="segments-top-languages" />
    </section>
  );
}

function Bars({ title, items, color, testId }: { title: string; items: EventChoice[]; color: string; testId: string }) {
  const [all, setAll] = useState(false);
  if (items.length === 0) return null;
  const max = Math.max(1, ...items.map((x) => x.visitors));
  const shown = all ? items : items.slice(0, 5);
  return (
    <div data-testid={testId}>
      <h3 className="mb-1 text-sm font-medium">{title}</h3>
      <ul className="space-y-1.5">
        {shown.map((x) => (
          <li key={x.value} data-testid="segments-top-row">
            <div className="flex items-baseline justify-between gap-3 text-sm">
              <span className="min-w-0 truncate">{x.value}</span>
              <span className="shrink-0 tabular-nums text-muted-foreground">{count(x.visitors)}</span>
            </div>
            <div className="mt-0.5 h-1.5 w-full rounded-full bg-muted" aria-hidden>
              <div className="h-1.5 rounded-full" style={{ width: `${(x.visitors / max) * 100}%`, background: color }} />
            </div>
          </li>
        ))}
      </ul>
      {items.length > 5 && (
        <button
          type="button"
          data-testid="segments-top-more"
          onClick={() => setAll((v) => !v)}
          className="mt-1 min-h-11 text-sm text-primary underline underline-offset-4 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:min-h-8"
        >
          {all ? "Show fewer" : `Show more (${items.length - 5})`}
        </button>
      )}
    </div>
  );
}
