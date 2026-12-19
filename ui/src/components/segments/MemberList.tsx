/**
 * MemberList — the members of a segment in the people scope (ADR-042):
 * the known users who match it and have a visit in the range, with the
 * columns of the app's user store (email, plan, ...), the last visit and
 * the visits. The server sorts and pages the list, so a segment of
 * millions sends one page (50 rows) to the browser. The accounts with no
 * visit in the range match too; they are one count line under the table
 * (noVisitCountText: before the first sign-in in the data it says "not
 * signed in since that day"), never rows. Download CSV asks for up to
 * 5,000 members with a visit, in the order on screen; the CLI lists all.
 */

import { useState } from "react";
import { ArrowDown, ArrowUp, ChevronLeft, ChevronRight, Download } from "lucide-react";

import { Button } from "@/components/ui/button";
import { queryEvents, useEventQuery, type EventMember, type EventMembers, type EventQueryBody } from "@/lib/queries";
import { cn } from "@/lib/utils";

import { noVisitCountText } from "./noVisit";

const count = (n: number) => n.toLocaleString("en-US");
/** The rows of one page (the server's MembersPageSize). */
const PAGE = 50;
/** The rows Download CSV asks for (the server's MaxMembers). */
const CSV_MAX = 5000;

/** A column of the table: a user store column (its name), last_visit or visits. */
type Sort = { key: string; desc: boolean };

function label(col: string): string {
  const s = col.replace(/_/g, " ").trim();
  return s ? s[0].toUpperCase() + s.slice(1) : col;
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

function save(text: string, filename: string) {
  const blob = new Blob([text], { type: "text/csv;charset=utf-8" });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  a.remove();
  URL.revokeObjectURL(url);
}

/** body: the v2 query of segment A in scope people, with members: true. */
export function MemberList({ body }: { body: EventQueryBody }) {
  const [sort, setSort] = useState<Sort>({ key: "visits", desc: true });
  const [page, setPage] = useState(0);
  // A new segment or range starts again at the first page.
  const bodyKey = JSON.stringify(body);
  const [seenKey, setSeenKey] = useState(bodyKey);
  if (seenKey !== bodyKey) {
    setSeenKey(bodyKey);
    setPage(0);
  }
  const sortParam = `${sort.desc ? "-" : ""}${sort.key}`;
  const q = useEventQuery({ ...body, members_sort: sortParam, members_page: page, members_limit: PAGE });
  const [csv, setCsv] = useState<{ busy: boolean; cut?: number; error?: string }>({ busy: false });

  const members = q.data?.segments[0]?.members;
  const range = q.data?.range;
  const error = q.isError ? (q.error instanceof Error ? q.error.message : String(q.error)) : "";

  if (!members) {
    if (error) return <ErrorLine text={error} />;
    return q.isPending ? (
      <section data-testid="segments-members" aria-busy="true" className="text-sm text-muted-foreground">
        Loading the members…
      </section>
    ) : null;
  }
  const stale = q.isPlaceholderData || q.data?.scope !== "people";
  const cols = members.columns;
  const visited = members.visited ?? members.rows.length;
  const idle = members.no_visit ?? 0;
  const from = members.offset;
  const to = from + members.rows.length;
  const pages = Math.max(1, Math.ceil(visited / PAGE));
  const cli = `clavesa segments members --source ${body.source} --start ${range?.start ?? ""} --end ${range?.end ?? ""} --segment '${JSON.stringify(body.segments[0])}' --csv`;

  const download = async () => {
    setCsv({ busy: true });
    try {
      const res = await queryEvents({ ...body, members_sort: sortParam, members_page: 0, members_limit: CSV_MAX });
      const m = res.segments[0]?.members;
      if (!m) throw new Error("The answer has no members.");
      save(membersCSV(m, m.rows), `members-${body.source}-${res.range.start}-${res.range.end}.csv`);
      const all = m.visited ?? m.rows.length;
      setCsv({ busy: false, cut: m.rows.length < all ? m.rows.length : undefined });
    } catch (e) {
      setCsv({ busy: false, error: e instanceof Error ? e.message : String(e) });
    }
  };
  const header = (key: string, text: string, numeric = false) => {
    const on = sort.key === key;
    return (
      <th key={key} scope="col" aria-sort={on ? (sort.desc ? "descending" : "ascending") : "none"} className={cn("whitespace-nowrap px-2 py-1 font-medium", numeric && "text-right")}>
        <button
          type="button"
          data-testid={`segments-members-sort-${key}`}
          onClick={() => {
            setSort(on ? { key, desc: !sort.desc } : { key, desc: key === "visits" || key === "last_visit" });
            setPage(0);
          }}
          className="inline-flex min-h-9 items-center gap-1 hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
        >
          {text}
          {on && (sort.desc ? <ArrowDown className="h-3 w-3" aria-hidden /> : <ArrowUp className="h-3 w-3" aria-hidden />)}
        </button>
      </th>
    );
  };
  const row = (m: EventMember) => (
    <tr key={m.id} data-testid="segments-members-row" className="border-t border-border">
      {cols.map((c, i) => (
        <td key={c} data-col={c} className="max-w-[16rem] truncate whitespace-nowrap px-2 py-1.5">
          {m.fields[i] || <span className="text-muted-foreground">–</span>}
        </td>
      ))}
      <td data-col="last_visit" className="whitespace-nowrap px-2 py-1.5 tabular-nums text-muted-foreground">
        {m.last_visit || "–"}
      </td>
      <td data-col="visits" className="px-2 py-1.5 text-right tabular-nums">
        {count(m.visits)}
      </td>
    </tr>
  );

  return (
    <section data-testid="segments-members" aria-label="Members" className={cn("space-y-2", stale && "opacity-60")}>
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h2 className="text-sm font-semibold text-muted-foreground">
          Members: <span data-testid="segments-members-n">{count(visited)}</span> with a visit
        </h2>
        {visited > 0 && (
          <Button type="button" variant="outline" size="sm" data-testid="segments-members-csv" disabled={csv.busy} onClick={download}>
            <Download className="h-4 w-4" aria-hidden />
            {csv.busy ? "Preparing CSV…" : "Download CSV"}
          </Button>
        )}
      </div>
      {visited > 0 && (
        <div className="overflow-x-auto rounded-md border border-border">
          <table data-testid="segments-members-table" className="w-full text-left text-sm">
            <thead className="bg-muted/50 text-muted-foreground">
              <tr>
                {cols.map((c) => header(c, label(c)))}
                {header("last_visit", "Last visit")}
                {header("visits", "Visits", true)}
              </tr>
            </thead>
            <tbody>{members.rows.map(row)}</tbody>
          </table>
        </div>
      )}
      {visited === 0 && idle === 0 && <p className="text-sm text-muted-foreground">No known user matches this segment.</p>}
      {visited > PAGE && (
        <nav aria-label="Member pages" className="flex items-center justify-between gap-2 text-sm text-muted-foreground">
          <span data-testid="segments-members-range" className="tabular-nums">
            {count(from + 1)}–{count(to)} of {count(visited)}
          </span>
          <span className="flex gap-2">
            <Button type="button" variant="outline" size="sm" data-testid="segments-members-prev" disabled={page === 0 || stale} onClick={() => setPage(page - 1)}>
              <ChevronLeft className="h-4 w-4" aria-hidden />
              Previous
            </Button>
            <Button type="button" variant="outline" size="sm" data-testid="segments-members-next" disabled={page + 1 >= pages || stale} onClick={() => setPage(page + 1)}>
              Next
              <ChevronRight className="h-4 w-4" aria-hidden />
            </Button>
          </span>
        </nav>
      )}
      {idle > 0 && (
        <p data-testid="segments-members-idle" className="text-sm text-muted-foreground">
          {noVisitCountText(idle, visited > 0, q.data?.sign_in_start, range?.start)}. They are not counted in the size.
        </p>
      )}
      {members.truncated && (
        <p data-testid="segments-members-truncated" className="text-sm text-muted-foreground">
          This page ends early to keep the answer under its size limit.
        </p>
      )}
      {csv.cut !== undefined && (
        <p data-testid="segments-members-csv-cut" className="text-sm text-muted-foreground">
          The CSV holds the first {count(csv.cut)} of {count(visited)} members, in the order on screen. All of them, on the Mac:{" "}
          <code data-testid="segments-members-cli" className="break-all font-mono text-xs">
            {cli}
          </code>
        </p>
      )}
      {csv.error && <ErrorLine text={csv.error} />}
      {error && <ErrorLine text={error} />}
    </section>
  );
}

function ErrorLine({ text }: { text: string }) {
  return (
    <p role="alert" className="rounded-md border border-destructive/40 bg-destructive/10 px-3 py-2 text-sm text-destructive">
      {text}
    </p>
  );
}
