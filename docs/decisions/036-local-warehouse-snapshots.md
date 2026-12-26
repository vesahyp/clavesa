---
adr: 36
title: A local-warehouse workspace publishes a catalog snapshot and its dashboards' widget results at run end; ad-hoc query stays on the Mac
date: 2026-11-17
status: Accepted
deciders: Vesa
---

# ADR 036: Local-warehouse snapshots for hosted pages

**Status**: Accepted (2026-11-17, Vesa: go on with the parity plan; parity slice 5).

## Context

Seven of the eleven hosted workspaces keep their data on the Mac (the
nightly site-traffic pipelines). The hosted UI shows them from the
summary the Mac publishes at the end of each run (ADR-032 section 2),
with a drill-down of runs, node rows, timings and failed-run logs
(`SummaryDrill`). Their data pages (Catalog, tables, Dashboards) say
"The data of this workspace is on the Mac" (ADR-033).

The hosted side cannot reach the Mac. To show a local workspace's
catalog and dashboards on the phone, the Mac must publish them.

## Decision

1. **What is published, with the summary, at the end of every local
   `clavesa pipeline run`** (the existing publish through the publisher
   role, `summaries/<name>.json`, or a sibling object):
   - **A catalog snapshot**: the catalog listing exactly as `GET
     /workspace/tables` answers on the Mac (tables, schemas, owning
     pipelines; no rows), and each table's newest 20 Delta snapshots
     (commit times and row counts), as the Catalog page reads them.
   - **Dashboard widget results**: each dataset of each dashboard in
     `.clavesa/dashboards/`, run with its controls' defaults, capped at
     the hosted row cap (1000 rows), with the specs themselves.
   - The time the snapshot was taken.
   The hosted Lambda answers those three reads from the stored snapshot
   and runs no SQL for these workspaces: a widget whose dataset is not in
   the snapshot is 403.
2. **No raw rows and no ad-hoc query.** Table previews, source previews
   and the Query page stay on the Mac for these workspaces ("Query runs
   on the Mac for this workspace").
3. **Personal data.** A workspace whose `clavesa.json` says
   `personal_data` publishes no widget results (a widget's SQL can read
   any schema); its catalog snapshot still goes, since it holds no rows.
4. **Size.** The published object stays under a fixed cap (proposed
   2 MB); widgets past the cap are left out with a note, never truncated
   silently.
5. **Freshness.** Pages show "as of <time>" for snapshot data. A
   dashboard with controls shows the default selection only: whatever
   the controls say, the stored result is the defaults' one. (Changed
   for `select` controls on 2026-12-22, below.)

## Consequences

- The phone shows the site-traffic dashboards and catalog with the data
  of the last run, at no Athena cost.
- The publish grows from about 100 to 160 KB to up to the cap, once per
  nightly run per workspace (S3 PUT, about $0).
- Widget results are aggregates the dashboard already shows, but they are
  copied to the personal account's hosted bucket. A workspace whose
  dashboards show personal data must not enable this (point 3 covers the
  registry flag; the dashboards themselves are the owner's choice).
- The local run takes longer by the time to run every widget once
  (seconds for the current dashboards).

## Update 2026-11-17 (slice 5 review)

Changed before it shipped (v2.27.9):

1. **Opt-in per workspace, off by default.** `"hosted": {"snapshot":
   true}` in `clavesa.json` turns it on (`clavesa workspace hosted enable
   --snapshot`; `--no-snapshot` turns it off). An upgrade publishes no
   snapshot until Vesa turns it on for that workspace.
2. **Personal data fails closed.** Values (widget results) are published
   only when `clavesa.json` says `"personal_data": false` explicitly;
   absent or true publishes names, types and counts only. The registry
   marks the seven traffic workspaces `personal_data`, and the Lambda
   serves no widget result for such an entry, whatever the Mac sent.
3. **The snapshot never costs the summary.** It has its own budget
   (15 seconds at first, 60 since 2026-12-06: ADR-037 found that 15
   covered one dashboard of a local warehouse at most) and publishes what finished, with notes; the role assume and
   the upload have their own 15 seconds.
4. **No path on the Mac.** Every catalog `location` is dropped, paths
   under the workspace become relative, and the publish drops a
   snapshot whose bytes still name the workspace root.

## Update 2026-11-22 (column tags)

The `personal_data` parts of this ADR are superseded by
`docs/ideas/column-tags.md`, slice 1b: the flag is removed from
`clavesa.json` and from the hosted registry. Lake Formation column tags
decide what a viewer reads of a cloud workspace.
A local workspace with `--snapshot` now publishes its widget results. A
local workspace whose snapshot holds no widget result lists no dashboards
on the hosted site, and a link to one shows a notice.

## Update 2026-12-20 (ADR-045 headlines)

The snapshot budget is 180 s, up from 60. With per-site Search Console
rows (ADR-045), a site workspace has three dashboards over two pipelines,
and at 60 s its snapshot left two headline datasets out on every publish
(tennis-traffic, kuuntele-traffic). The datasets of headline widgets now
run first, across all dashboards, so a snapshot that still runs out
leaves out the others. The nightly run takes up to 2 minutes longer per
such workspace.

## Update 2026-12-22 (select controls)

A `select` control works on a hosted local workspace. Until now its option
query was 403, so the picker listed the default only, and any other value
(a shared link, for example) showed the default's numbers under its own
name.

1. The snapshot carries the option list of each `select` control, and for
   each dataset that reads the control one result per value (the first 50
   values of a control, 1000 rows each). One control is varied at a time,
   the others at their default: all combinations would multiply.
2. The hosted API compares the picked values with the ones a result was
   computed with. A selection with no published result is 403 with a
   notice, never the default's numbers. A time range still shows the
   default period.
3. These queries, option lists included, run last, inside the same
   180 s, and at the 2 MB cap
   their results are dropped before any other part of the snapshot, so
   they never cost a widget, an event extract or a sample.
4. The option lists have their own field (`options`), apart from
   `widgets`: a hosted server older than this answers any query it finds
   in `widgets` and ignores the picked value, so it must not find them.

## Update 2026-12-26 (time, and what an incomplete publish is)

This replaces the fixed 180 s above, and the rule that a failed publish
never changes the exit code of a run.

A workspace of all sites has 127 queries in its snapshot. On a quiet Mac
they fit in 180 s, on a loaded one they do not, and the picks are last, so
a picked site had no result while the run exited 0.

1. The snapshot has 180 s, plus 10 s for each query and each catalog
   table. The limit stops a run that hangs. It no longer decides how much
   of a workspace is published.
2. Four queries run at once, in the same order as before (headlines first,
   picks last). In the local query worker, Delta rebuilds a table's file
   list in 4 tasks, not its default 50: that was most of the work of a
   query on a small table. The same 127 queries took 166 s one at a time,
   135 s four at a time, and 80 s with both, on a loaded Mac, with the same
   results.
3. A publish is incomplete when a query or a read failed, time ran out, or
   the snapshot was dropped because it named a path on the Mac. What
   finished is published, and `pipeline run` and `workspace summary
   --publish` name the rest and exit non-zero, as they do when the publish
   fails. What a fixed limit leaves out (the 2 MB cap, the first 50 values
   of a control, a control with no default) stays a note.
4. The run's own record keeps the result of the pipeline: its tables are
   written and right, and the next run must not treat them as failed.
