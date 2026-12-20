/**
 * WorkspaceHeadlines (ADR-045): the widgets a workspace marks
 * `"headline": true` in its own dashboards, drawn with the dashboard widget
 * renderer. The first four, one per row on a phone and two per row from md
 * up. A tap on a chart opens its dashboard.
 *
 * Each workspace is asked on its own API base, so the viewer boundary of
 * ADR-035 is the server's: a refused list shows nothing, a refused headline
 * one muted note, and nothing else on the card changes. The widget renderer (recharts) loads
 * lazily, so a page that shows no headline does not fetch it.
 */

import { Suspense, lazy, useMemo, type ReactNode } from "react";
import { Link } from "react-router-dom";

import {
  resolveControlDefaults,
  useDashboardHeadlines,
  useDashboardQuery,
  type DashboardHeadline,
} from "@/lib/queries";

const MAX_HEADLINES = 4;

const Widget = lazy(() =>
  import("@/components/dashboards/Widget").then((m) => ({ default: m.Widget })),
);

export interface WorkspaceHeadlinesProps {
  /** The workspace's API base, "/w/<name>/api" or the page's own "/api". */
  apiBase: string;
  /**
   * Where the workspace lives for a plain link, "/w/<name>". Ignored with
   * `inApp`.
   */
  basePath?: string;
  /** Link with the in-app router to /dashboards/<slug> (the workspace's own pages). */
  inApp?: boolean;
}

export function WorkspaceHeadlines({ apiBase, basePath = "", inApp = false }: WorkspaceHeadlinesProps) {
  const { data, error, isLoading } = useDashboardHeadlines(apiBase);
  if (isLoading) {
    return (
      <div data-testid="workspace-headlines-skeleton" className="mt-2 h-28 animate-pulse rounded-lg bg-muted/60" />
    );
  }
  // No list (a local workspace that publishes no dashboard results answers
  // 403): the card shows no headline and no note.
  if (error) return null;
  const list = (data ?? []).slice(0, MAX_HEADLINES);
  if (list.length === 0) return null;
  return (
    <div
      data-testid="workspace-headlines"
      data-count={list.length}
      className="mt-2 grid grid-cols-1 gap-2 md:grid-cols-2"
    >
      {list.map((h) => (
        <Headline key={`${h.dashboard}/${h.widget.id}`} h={h} apiBase={apiBase} basePath={basePath} inApp={inApp} />
      ))}
    </div>
  );
}

function Note({ children, testId = "workspace-headline-note" }: { children: ReactNode; testId?: string }) {
  return (
    <p data-testid={testId} className="mt-2 truncate text-xs text-muted-foreground">
      {children}
    </p>
  );
}

function Headline({
  h,
  apiBase,
  basePath,
  inApp,
}: {
  h: DashboardHeadline;
  apiBase: string;
  basePath: string;
  inApp: boolean;
}) {
  // The dashboard page's own defaults for its controls (a period from the
  // grain of the datasets' SQL, a select's first option), without the URL.
  const params = useMemo(
    () => (h.controls.length ? resolveControlDefaults(h.controls, [h.dataset]) : undefined),
    [h.controls, h.dataset],
  );
  // The same query the widget makes (one cache entry), to tell a refused
  // or failed one from a result: that is a one-line note, not a red card.
  const q = useDashboardQuery(h.dataset.sql, h.dataset.dir, params, apiBase);
  const to = `/dashboards/${encodeURIComponent(h.dashboard)}`;
  const attrs = { "data-testid": "workspace-headline", "data-dashboard": h.dashboard, "data-widget": h.widget.id };
  if (q.error) {
    return (
      <div {...attrs} className="min-w-0">
        <Note>{h.widget.title || h.widget.id}: not available here.</Note>
      </div>
    );
  }
  // The height the dashboard page gives the widget (rows of 80 px, see
  // gridAutoRows in pages/Dashboard.tsx), so legends and ranked lists fit
  // as they do there; at least 3 rows.
  const body = (
    <div className="min-w-0" style={{ height: Math.max(3, h.widget.layout.h) * 80 }}>
      <Suspense fallback={<div className="h-full animate-pulse rounded-xl bg-muted/60" />}>
        <Widget
          widget={h.widget}
          sql={h.dataset.sql}
          dir={h.dataset.dir}
          params={params}
          apiBase={apiBase}
          inGrid
        />
      </Suspense>
    </div>
  );
  const cls = "block min-w-0 rounded-xl focus-visible:outline focus-visible:outline-2 focus-visible:outline-primary";
  return (
    <div {...attrs} className="min-w-0">
      {inApp ? (
        <Link to={to} className={cls} aria-label={h.widget.title}>
          {body}
        </Link>
      ) : (
        <a href={`${basePath}${to}`} className={cls} aria-label={h.widget.title}>
          {body}
        </a>
      )}
    </div>
  );
}
