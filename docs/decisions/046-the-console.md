---
adr: 46
title: The web UI is a console over workspaces; the home page shows workspace health only, and a workspace reads another workspace's tables through a workspace source
date: 2026-12-21
status: Accepted
deciders: Vesa
---

# 046: The console

Supersedes points 3 and 5 of [ADR-045](045-workspace-headlines.md).
Adds to [ADR-033](033-hosted-ui-parity.md) (hosted is the
local UI minus writes), [ADR-035](035-per-workspace-viewers.md)
(per-workspace viewers), [ADR-036](036-local-warehouse-snapshots.md)
(local-warehouse snapshots) and [ADR-017](017-workspace-source-registry.md)
(source registry).

## Context

ADR-045 put up to 4 headline widgets of each workspace on the home page
and told a workspace that wants another workspace's data to import it
again. A review of v2.34.8 on 2026-12-21 (the live https://ui.clavesa.dev
and `clavesa ui`, tennis-traffic, iPhone 16 width) found:

- The home page became a board of one kind of data. Every site workspace
  marked the same widgets, so the hosted home page on a phone was about
  12,700 px of traffic and search charts, with "No rows" charts on 4
  cards and the cloud workspaces at the bottom. The mechanism was
  generic; the page was not.
- Hosted was not the local UI minus writes. The source registry, the
  lineage, runner requirements, notebooks and table rows were not
  published, so those pages said "on the Mac". The phone pipeline page
  showed run charts only, local and hosted, with no steps. Local and
  hosted had two different phone bottom bars.
- The hosted `/stats` page drew data of one workspace in the core.
- Re-import per workspace (ADR-045 point 5) copies the same upstream
  into every workspace that wants it, and an all-workspaces view would
  re-process every workspace's raw data. Clavesa had no way to read
  another workspace's output table.

Vesa chose Option A of that review, "the console", on 2026-12-21.

## Decision

1. **The web UI shows what clavesa is.** For any workspace: its inputs,
   its pipelines with their steps, its output tables, its runs and its
   dashboards. Data charts appear only inside a workspace's dashboards.
2. **The home page shows workspace health only.** Each card shows runs,
   failures, freshness and cost: numbers about the processing, true for
   any data. It draws no widget of any workspace. This supersedes ADR-045
   point 3. The `headline: true` flag stays: a workspace's own overview
   shows its headline widgets, and `clavesa dashboards headlines` lists
   them.
3. **One navigation.** Local, multi-workspace and hosted, desktop and
   phone, a workspace has the same places in the same order: Overview,
   Inputs, Pipelines, Outputs, Dashboards. Runs are reached from
   Overview and from each pipeline. The other pages (sources'
   credentials, runner, notebooks, query, segments and the rest) stay
   reachable from a "More" entry.
4. **Hosted publishes what it lacked, read-only.** A local workspace's
   publish adds the source registry (references only: names, kinds,
   locations, the credential's name, never a secret), the lineage, the
   runner requirements and the notebooks. Its snapshot adds, per output
   table, the size, the row count and the first rows (at most 20 per
   table, within the snapshot's cap). This changes ADR-036 point 2 for
   output tables: a small sample of rows is published; ad-hoc query and
   source previews stay on the Mac. It also supersedes ADR-037 point 3
   ("they do not get the rows") for output tables: a viewer of the
   workspace gets each output table's first rows, while segment session
   rows and event extracts stay off the hosted pages. A cloud workspace
   reads the same things through its reader role, as before.
5. **A pipeline's steps, on the phone too.** The pipeline page has a
   Steps view: each step, its inputs and outputs, and a tap that opens
   its SQL or Python read-only. Local and hosted.
6. **No data of one kind in the core.** The hosted `/stats` page leaves
   clavesa. The workspace whose data it drew shows it as a dashboard.
7. **A workspace reads another workspace's table through a source.**
   A new source kind, `workspace`:
   `{"kind":"workspace","workspace":"<name>","table":"<schema.table>"}`.
   Clavesa resolves it through the producing workspace: on the same Mac
   through the workspaces root, in the cloud through the producer's Glue
   table and a reader role. Because clavesa knows the producer, the
   reader's Inputs page shows the producer's freshness, the producer's
   Outputs page shows which workspaces read a table, and the lineage
   crosses workspaces. This supersedes ADR-045 point 5: a workspace that
   wants another workspace's data reads its table and does not import the
   upstream again.
8. **The viewer boundary does not change.** Every newly published file
   is served through `/w/<name>/api/...`, which answers 404 for a
   workspace the viewer may not see (ADR-035). A reader workspace shows
   the producer's name and freshness on its own pages; it never serves
   the producer's inputs, outputs or rows. A viewer of the producer sees
   "read by <name>" and nothing of the reader.

## Consequences

- The home page is short on the phone and makes fewer requests: no
  headline queries. Numbers about the data are one tap further, in a
  workspace's overview or dashboards. A pinned dashboard on the home page
  (Option B of the review) is a later, small step on top of this.
- The publish grows by the registry, lineage, requirements, notebooks
  and the sample rows. The sample rows of every output table are copied
  to the hosted bucket; a workspace that must not publish rows keeps
  `hosted.snapshot` off, as today.
- A reader workspace depends on its producers' runs. A nightly reader
  runs after its producers; clavesa shows a stale input, it does not
  order runs across workspaces.
- On the Mac the workspace source reads Delta files of another
  workspace's warehouse directly: the two workspaces must be under the
  same workspaces root. In the cloud the reader's role needs read access
  to the producer's Glue database and S3 prefix, which is one IAM grant
  per pair of workspaces.
- Workspaces that imported the same upstream again (ADR-045 point 5,
  Search Console in each site workspace) can drop that import once a
  reader workspace serves the view that needed it. Each keeps it while
  its own dashboards still read it.
