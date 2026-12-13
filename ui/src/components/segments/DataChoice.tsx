/**
 * DataChoice — which table the segment builder uses (ADR-038 point 1).
 * One list: every table of the workspace, the current one marked. A
 * Ready table is used as it is; for any other table an admin chooses
 * which column is the visitor, the time, the page, the referrer and the
 * event name, from all its columns. The guess from the column names only
 * pre-fills them; where it found no visitor or time column, a note under
 * the name says so (Vesa, 2026-12-08). Viewers see the chosen columns but
 * cannot change them.
 */

import { useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { Check, ChevronRight } from "lucide-react";

import { Button } from "@/components/ui/button";
import { Skeleton } from "@/components/ui/skeleton";
import {
  deleteSegmentMapping,
  saveSegmentMapping,
  segmentTablesKey,
  useSegmentTables,
  type EventSource,
  type SegmentRoles,
  type SegmentUsers,
  type SegmentTable,
} from "@/lib/queries";
import { cn } from "@/lib/utils";

type Role = keyof SegmentRoles;

const ROLES: { role: Role; label: string; required?: boolean; help?: string; testId?: string }[] = [
  { role: "visitor", label: "Visitor" },
  { role: "time", label: "Time", required: true },
  { role: "page", label: "Page" },
  { role: "referrer", label: "Referrer" },
  { role: "event", label: "Event name" },
  { role: "properties", label: "Properties" },
  { role: "session", label: "Session" },
  {
    role: "person",
    label: "Person",
    help: "the pipeline's person_id: the signed-in user, else the browser",
  },
];

export function DataChoice({
  sources,
  current,
  onPick,
}: {
  sources: EventSource[];
  current: string;
  onPick: (slug: string) => void;
}) {
  const q = useSegmentTables(true);
  const [editing, setEditing] = useState<SegmentTable | null>(null);

  if (q.isPending) return <Skeleton className="h-32 w-full" />;
  if (q.isError) {
    return (
      <p role="alert" className="rounded-md border border-destructive/40 bg-destructive/10 px-3 py-2 text-sm text-destructive">
        {q.error instanceof Error ? q.error.message : String(q.error)}
      </p>
    );
  }
  const { tables, can_map: canMap } = q.data;
  if (editing) {
    return <Columns table={editing} tables={tables} canMap={canMap} onDone={() => setEditing(null)} />;
  }
  const title = (slug: string) => sources.find((s) => s.slug === slug)?.title || slug;

  return (
    <div data-testid="segments-data-list" className="rounded-lg border border-border bg-card">
      {tables.length === 0 && <p className="p-3 text-sm text-muted-foreground">No tables yet.</p>}
      <ul className="divide-y divide-border">
        {tables.map((t) => {
          const name = t.table;
          if (t.sources.length > 0) {
            return t.sources.map((slug) => (
              <li key={slug} className="flex items-center">
                <button
                  type="button"
                  data-testid="segments-data-source"
                  aria-current={slug === current || undefined}
                  onClick={() => onPick(slug)}
                  className="flex min-h-12 flex-1 items-center gap-3 px-3 py-2 text-left focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                >
                  <span className="w-4 shrink-0 text-primary">{slug === current && <Check className="h-4 w-4" aria-label="In use" />}</span>
                  <span className="min-w-0 flex-1">
                    <span className="block truncate text-base pointer-fine:text-sm">{title(slug)}</span>
                    <span className="block truncate text-xs text-muted-foreground">
                      {name}
                      {t.status === "ready" ? ", ready" : ", your columns"}
                    </span>
                  </span>
                </button>
                {t.status === "mapped" && (
                  <button
                    type="button"
                    data-testid="segments-data-columns"
                    onClick={() => setEditing(t)}
                    className="min-h-12 px-3 text-sm text-primary underline underline-offset-4 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                  >
                    Columns
                  </button>
                )}
              </li>
            ));
          }
          const cannot = t.status === "cannot";
          const sub = cannot
            ? `Cannot make segments: ${t.reason}`
            : t.status === "mapped"
              ? "Columns chosen. The data comes with the Mac's next run."
              : canMap
                ? t.note || "Choose columns"
                : "No columns chosen yet";
          return (
            <li key={`${t.database}.${t.table}`}>
              <button
                type="button"
                data-testid="segments-data-table"
                data-status={t.status}
                disabled={cannot || (t.status === "map" && !canMap)}
                onClick={() => setEditing(t)}
                className={cn(
                  "flex min-h-12 w-full items-center gap-3 px-3 py-2 text-left focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
                  cannot && "opacity-50",
                )}
              >
                <span className="w-4 shrink-0" />
                <span className="min-w-0 flex-1">
                  <span className="block truncate text-base pointer-fine:text-sm">{name}</span>
                  <span className="block text-xs text-muted-foreground">{sub}</span>
                </span>
                {!cannot && (t.status === "mapped" || canMap) && <ChevronRight className="h-4 w-4 text-muted-foreground" aria-hidden />}
              </button>
            </li>
          );
        })}
      </ul>
    </div>
  );
}

/** The columns of one table: a select per role (admins), or the list. */
function Columns({
  table,
  tables,
  canMap,
  onDone,
}: {
  table: SegmentTable;
  tables: SegmentTable[];
  canMap: boolean;
  onDone: () => void;
}) {
  const qc = useQueryClient();
  const start: SegmentRoles = table.mapping?.roles ?? table.suggest;
  const [roles, setRoles] = useState<SegmentRoles>(start);
  const [users, setUsers] = useState<Partial<SegmentUsers>>(table.mapping?.users ?? table.suggest_users ?? {});
  const usersColumns = tables.find((t) => `${t.database}.${t.table}` === users.table)?.columns ?? [];
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState("");
  const [saved, setSaved] = useState(false);

  const run = async (fn: () => Promise<unknown>) => {
    setBusy(true);
    setErr("");
    try {
      const res = await fn();
      qc.setQueryData(segmentTablesKey, res);
      return true;
    } catch (e) {
      setErr(e instanceof Error ? e.message : String(e));
      return false;
    } finally {
      setBusy(false);
    }
  };

  return (
    <div data-testid="segments-columns" className="space-y-3 rounded-lg border border-border bg-card p-3">
      <h2 className="truncate text-base font-semibold">{table.table}</h2>
      {saved ? (
        <p data-testid="segments-columns-saved" className="text-sm">
          Saved. The Mac builds this data on its next run; then it is in this list.
        </p>
      ) : (
        <>
          <dl className="space-y-2">
            {ROLES.map(({ role, label, required, help, testId }) => {
              const options = table.columns;
              return (
                <div key={role} className="flex items-center gap-3">
                  <dt className="w-24 shrink-0 text-sm text-muted-foreground">{label}</dt>
                  <dd className="min-w-0 flex-1">
                    {canMap ? (
                      <select
                        aria-label={label}
                        data-testid={testId ?? `segments-role-${role}`}
                        value={roles[role] ?? ""}
                        onChange={(e) => setRoles({ ...roles, [role]: e.target.value || undefined })}
                        className="h-11 w-full rounded-md border border-input bg-background px-2 text-base focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:h-9 pointer-fine:text-sm"
                      >
                        <option value="">{required ? "Choose" : "None"}</option>
                        {options.map((c) => (
                          <option key={c.name} value={c.name}>
                            {c.name} ({c.type})
                          </option>
                        ))}
                      </select>
                    ) : (
                      <span className="text-base pointer-fine:text-sm">{roles[role] || "None"}</span>
                    )}
                    {help && <span className="mt-0.5 block text-xs text-muted-foreground">{help}</span>}
                  </dd>
                </div>
              );
            })}
          </dl>
          <div data-testid="map-users" className="space-y-2 border-t border-border pt-3">
            <h3 className="text-sm font-medium">Users</h3>
            {[
              { key: "table", label: "Table", testId: "map-users-table", list: tables.map((t) => `${t.database}.${t.table}`), none: "None" },
              { key: "user", label: "User id", testId: "map-users-user", list: usersColumns.map((c) => c.name), none: "Choose" },
              { key: "plan", label: "Plan", testId: "map-users-plan", list: usersColumns.map((c) => c.name), none: "None" },
            ].map(({ key, label, testId, list, none }) => {
              const value = (users as Record<string, string | undefined>)[key] ?? "";
              return (
                <div key={key} className="flex items-center gap-3">
                  <span className="w-24 shrink-0 text-sm text-muted-foreground">{label}</span>
                  <div className="min-w-0 flex-1">
                    {canMap ? (
                      <select
                        aria-label={`Users ${label}`}
                        data-testid={testId}
                        value={value}
                        disabled={key !== "table" && !users.table}
                        onChange={(e) => setUsers(key === "table" ? (e.target.value ? { table: e.target.value } : {}) : { ...users, [key]: e.target.value || undefined })}
                        className="h-11 w-full rounded-md border border-input bg-background px-2 text-base focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:h-9 pointer-fine:text-sm"
                      >
                        <option value="">{none}</option>
                        {value && !list.includes(value) && <option value={value}>{value}</option>}
                        {list.map((n) => (
                          <option key={n} value={n}>
                            {n}
                          </option>
                        ))}
                      </select>
                    ) : (
                      <span className="text-base pointer-fine:text-sm">{value || "None"}</span>
                    )}
                  </div>
                </div>
              );
            })}
          </div>
          {canMap && (
            <p className="text-xs text-muted-foreground">
              Visitor or Session, and Time, are needed. Every key of the Properties reaches the data.
            </p>
          )}
        </>
      )}
      {err && (
        <p role="alert" className="rounded-md border border-destructive/40 bg-destructive/10 px-3 py-2 text-sm text-destructive">
          {err}
        </p>
      )}
      <div className="flex flex-wrap gap-2">
        {canMap && !saved && (
          <Button
            className="min-h-11 pointer-fine:min-h-9"
            data-testid="segments-columns-save"
            disabled={busy || !roles.time || !(roles.visitor || roles.session)}
            onClick={async () => {
              if (await run(() => saveSegmentMapping(`${table.database}.${table.table}`, roles, users.table && users.user ? { table: users.table, user: users.user, ...(users.plan ? { plan: users.plan } : {}) } : undefined))) setSaved(true);
            }}
          >
            Save columns
          </Button>
        )}
        {canMap && !saved && table.mapping && (
          <Button
            variant="ghost"
            className="min-h-11 pointer-fine:min-h-9"
            data-testid="segments-columns-remove"
            disabled={busy}
            onClick={async () => {
              if (!window.confirm(`Remove the columns of ${table.table}?`)) return;
              if (await run(() => deleteSegmentMapping(`${table.database}.${table.table}`))) onDone();
            }}
          >
            Remove
          </Button>
        )}
        <Button variant="secondary" className="min-h-11 pointer-fine:min-h-9" data-testid="segments-columns-back" onClick={onDone}>
          {saved || !canMap ? "Back" : "Cancel"}
        </Button>
      </div>
    </div>
  );
}
