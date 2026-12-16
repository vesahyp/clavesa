/**
 * MemberList — the members of a segment in the people scope (ADR-042):
 * the known users who match it, with the columns of the app's user store
 * (email, plan, ...), the last visit and the visits in the range. The
 * accounts with no visit in the range match too; they are listed apart,
 * under their own heading. Sort by any column; Download CSV writes the
 * same columns as `clavesa segments members --csv`.
 */

import { useMemo, useState } from "react";
import { ArrowDown, ArrowUp, Download } from "lucide-react";

import { Button } from "@/components/ui/button";
import type { EventMember, EventMembers } from "@/lib/queries";
import { cn } from "@/lib/utils";

const count = (n: number) => n.toLocaleString("en-US");
const PAGE = 100;

/** A column of the table: a user store field (its index), or one of ours. */
type ColKey = number | "last_visit" | "visits";
type Sort = { key: ColKey; desc: boolean };

function label(col: string): string {
  const s = col.replace(/_/g, " ").trim();
  return s ? s[0].toUpperCase() + s.slice(1) : col;
}

function valueOf(m: EventMember, key: ColKey): string | number {
  if (key === "visits") return m.visits;
  if (key === "last_visit") return m.last_visit;
  return m.fields[key] ?? "";
}

function compare(a: EventMember, b: EventMember, s: Sort): number {
  const x = valueOf(a, s.key);
  const y = valueOf(b, s.key);
  // Empty values go last in both directions.
  if (x === "" && y !== "") return 1;
  if (y === "" && x !== "") return -1;
  const c = typeof x === "number" && typeof y === "number" ? x - y : String(x).localeCompare(String(y), undefined, { numeric: true });
  return (s.desc ? -c : c) || a.id.localeCompare(b.id);
}

/** A cell of the CSV: a value a spreadsheet would run as a formula (=, +, - or @ first) gets a ' in front, as in the CLI. */
function csvCell(raw: string): string {
  const v = /^[=+\-@]/.test(raw) ? `'${raw}` : raw;
  return /[",\n\r]/.test(v) ? `"${v.replace(/"/g, '""')}"` : v;
}

/** The CSV of a member list: the store's columns, then last_visit, visits, no_visit, id. */
export function membersCSV(m: EventMembers, rows: EventMember[]): string {
  const head = [...m.columns, "last_visit", "visits", "no_visit", "id"];
  const lines = [head.map(csvCell).join(",")];
  for (const r of rows) {
    const cells = [...m.columns.map((_, i) => r.fields[i] ?? ""), r.last_visit, String(r.visits), String(r.no_visit), r.id];
    lines.push(cells.map(csvCell).join(","));
  }
  return lines.join("\r\n") + "\r\n";
}

export function MemberList({
  members,
  loading,
  stale,
  filename,
  cli,
}: {
  members: EventMembers | null | undefined;
  loading: boolean;
  stale: boolean;
  filename: string;
  /** The CLI command that lists every member of this segment, for a cut list. */
  cli: string;
}) {
  const [sort, setSort] = useState<Sort>({ key: "visits", desc: true });
  const [all, setAll] = useState(false);
  const cols = members?.columns ?? [];
  const sorted = useMemo(() => {
    const rows = members?.rows ?? [];
    const visited = rows.filter((r) => !r.no_visit).sort((a, b) => compare(a, b, sort));
    const idle = rows.filter((r) => r.no_visit).sort((a, b) => compare(a, b, sort));
    return { visited, idle };
  }, [members, sort]);

  if (!members) {
    return loading ? (
      <section data-testid="segments-members" aria-busy="true" className="text-sm text-muted-foreground">
        Loading the members…
      </section>
    ) : null;
  }
  const total = sorted.visited.length + sorted.idle.length;
  // The whole list's counts: a cut list holds fewer rows.
  const visitedAll = members.visited ?? sorted.visited.length;
  const idleAll = members.no_visit ?? sorted.idle.length;
  const download = () => {
    const blob = new Blob([membersCSV(members, [...sorted.visited, ...sorted.idle])], { type: "text/csv;charset=utf-8" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = filename;
    document.body.appendChild(a);
    a.click();
    a.remove();
    URL.revokeObjectURL(url);
  };
  const header = (key: ColKey, text: string, numeric = false) => {
    const on = sort.key === key;
    return (
      <th key={String(key)} scope="col" aria-sort={on ? (sort.desc ? "descending" : "ascending") : "none"} className={cn("whitespace-nowrap px-2 py-1 font-medium", numeric && "text-right")}>
        <button
          type="button"
          data-testid={`segments-members-sort-${typeof key === "number" ? cols[key] : key}`}
          onClick={() => setSort(on ? { key, desc: !sort.desc } : { key, desc: key === "visits" || key === "last_visit" })}
          className="inline-flex min-h-9 items-center gap-1 hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
        >
          {text}
          {on && (sort.desc ? <ArrowDown className="h-3 w-3" aria-hidden /> : <ArrowUp className="h-3 w-3" aria-hidden />)}
        </button>
      </th>
    );
  };
  const row = (m: EventMember) => (
    <tr key={m.id} data-testid={m.no_visit ? "segments-members-idle-row" : "segments-members-row"} className="border-t border-border">
      {cols.map((c, i) => (
        <td key={c} data-col={c} className="max-w-[16rem] truncate whitespace-nowrap px-2 py-1.5">
          {m.fields[i] || <span className="text-muted-foreground">–</span>}
        </td>
      ))}
      <td data-col="last_visit" className="whitespace-nowrap px-2 py-1.5 tabular-nums text-muted-foreground">
        {m.last_visit || "–"}
      </td>
      <td data-col="visits" className="px-2 py-1.5 text-right tabular-nums">
        {m.no_visit ? <span className="text-muted-foreground">0</span> : count(m.visits)}
      </td>
    </tr>
  );
  const visited = all ? sorted.visited : sorted.visited.slice(0, PAGE);
  const idle = all ? sorted.idle : sorted.idle.slice(0, Math.max(0, PAGE - visited.length));
  const hidden = total - visited.length - idle.length;

  return (
    <section data-testid="segments-members" aria-label="Members" className={cn("space-y-2", stale && "opacity-60")}>
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h2 className="text-sm font-semibold text-muted-foreground">
          Members: <span data-testid="segments-members-n">{count(visitedAll)}</span> with a visit
          {idleAll > 0 && (
            <>
              , <span data-testid="segments-members-idle-n">{count(idleAll)}</span> with no visit in this range
            </>
          )}
        </h2>
        {total > 0 && (
          <Button type="button" variant="outline" size="sm" data-testid="segments-members-csv" onClick={download}>
            <Download className="h-4 w-4" aria-hidden />
            Download CSV
          </Button>
        )}
      </div>
      {total === 0 ? (
        <p className="text-sm text-muted-foreground">No known user matches this segment.</p>
      ) : (
        <div className="overflow-x-auto rounded-md border border-border">
          <table data-testid="segments-members-table" className="w-full text-left text-sm">
            <thead className="bg-muted/50 text-muted-foreground">
              <tr>
                {cols.map((c, i) => header(i, label(c)))}
                {header("last_visit", "Last visit")}
                {header("visits", "Visits", true)}
              </tr>
            </thead>
            <tbody>{visited.map(row)}</tbody>
            {idle.length > 0 && (
              <tbody data-testid="segments-members-idle">
                <tr className="border-t-2 border-border bg-muted/30">
                  <th scope="rowgroup" colSpan={cols.length + 2} className="px-2 py-1.5 text-left text-xs font-medium text-muted-foreground">
                    No visit in this range: {count(idleAll)} {idleAll === 1 ? "account" : "accounts"}, not counted in the size
                  </th>
                </tr>
                {idle.map(row)}
              </tbody>
            )}
          </table>
        </div>
      )}
      {hidden > 0 && (
        <button
          type="button"
          data-testid="segments-members-more"
          onClick={() => setAll(true)}
          className="min-h-11 text-sm text-primary underline underline-offset-4 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring pointer-fine:min-h-8"
        >
          Show all ({count(hidden)} more)
        </button>
      )}
      {members.truncated && (
        <p data-testid="segments-members-truncated" className="text-sm text-muted-foreground">
          The list is cut: it shows {count(total)} of {count(visitedAll + idleAll)} members, the ones with the most visits first, to keep the
          answer under its size limit. Download CSV holds the same {count(total)}. All of them, on the Mac:{" "}
          <code data-testid="segments-members-cli" className="break-all font-mono text-xs">{cli}</code>
        </p>
      )}
    </section>
  );
}
