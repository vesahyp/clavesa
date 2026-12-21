---
adr: 45
title: A workspace marks headline widgets in its own dashboards, and the home page shows them for each workspace the viewer may see
date: 2026-12-20
status: Accepted; points 3 and 5 superseded by 046
deciders: Vesa
---

# 045: Workspace headlines on the home page

Adds to [ADR-021](021-dashboards-as-iac.md) (dashboards as IaC),
[ADR-032](032-hosted-read-only-ui.md) (hosted read-only UI),
[ADR-035](035-per-workspace-viewers.md) (per-workspace viewers) and
[ADR-036](036-local-warehouse-snapshots.md) (local-warehouse snapshots).

## Context

A person with more than one workspace has no single place that shows
what the data says. The Workspaces page (the hosted home page, and the
root of `clavesa ui --workspaces`) shows each workspace's health: runs,
failures, cost, freshness. To see a number from the data, the person
opens one workspace, then its dashboards, then the next workspace.

Vesa has 12 hosted workspaces and asked for "a single place to see all
sites ... in one place. Now each site data is scattered" (2026-12-20).
His follow-up set the rule for the answer: "Clavesa is a data processing
tool. It should not assume to process any specific kind of data". So
clavesa gets no concept of a site, a visitor or a search. What the data
means stays in each workspace's pipelines and dashboards.

What exists today:

- Dashboards are JSON specs in `.clavesa/dashboards/` with datasets and
  widgets (ADR-021). Each workspace's dashboards are its own.
- A local-warehouse workspace publishes every dataset result with its
  summary (ADR-036), so the hosted Lambda serves its dashboards with no
  SQL. A cloud workspace's dashboards run on Athena through its reader
  role.
- ADR-035 decides who sees which workspace, by Cognito group.

## Decision

1. **A widget can be a headline.** A dashboard widget takes
   `"headline": true`. The workspace picks its headlines in its own
   dashboard specs, with the tools that already write them
   (`clavesa dashboards apply`). Nothing else is configured: no new
   field in `clavesa.json`, no list in the hosted registry.
2. **One service call lists them.** `DashboardHeadlines` returns, in
   order (dashboard slug, then the widget's grid position), each headline
   widget with its dashboard's slug and title, its dataset and the
   dashboard's controls. HTTP: `GET /dashboards/headlines`. CLI:
   `clavesa dashboards headlines [--json]` (ADR-015). The data comes from
   the read that exists, `POST /dashboards/query`, with the controls'
   defaults: on a local workspace the hosted Lambda answers it from the
   published snapshot, on a cloud workspace Athena runs it.
3. **The home page shows them.** Each workspace card on the Workspaces
   page draws up to 4 headline widgets with the dashboard widget renderer,
   charts first and phone first. A tap on a chart opens its dashboard in
   that workspace. A workspace with no headline shows its card as today.
   The workspace's own overview page shows the same headlines, so a
   viewer of one workspace, whom `/` sends straight to it, sees them too.
4. **The viewer boundary does not change.** The home page asks only for
   the workspaces that `GET /api/workspaces` lists, which ADR-035 already
   limits to the viewer's groups. Each headline request goes through
   `/w/<name>/api/...`, which answers 404 for a workspace the viewer may
   not see. There is no cross-workspace endpoint.
5. **Data from other workspaces is the workspace's own work.** When one
   workspace's dashboard needs data that another workspace also imports,
   the workspace reads it with the sources clavesa has: it registers its
   own source for the same upstream and filters in its own SQL. Clavesa
   adds no join and no cross-workspace read for this. (The first use is
   Search Console: each site workspace registers a `search-console`
   source on the shared domain property and keeps the rows of its own
   host. That recipe is in `docs/cookbook/search-console.md`.)
6. **The principle.** The core (service, API, UI, hosted server) holds no
   concept of a kind of data. Kinds live in source connectors, cookbook
   recipes and workspaces. This rule goes into `CLAUDE.md` with this ADR.

## Consequences

- Anyone with more than one workspace gets one page with a chart per
  workspace. A webbaa viewer of `web-traffic` sees that workspace's
  headlines on the page they land on. A team with ten pipelines sees ten
  workspaces' key numbers without opening one.
- A viewer of one workspace sees only that workspace's headlines: the
  boundary is the one of ADR-035, with no new rule to get wrong.
- Cost: the home page makes one request per workspace for the list of
  headlines and one per headline for its data. For a local workspace
  these read the stored snapshot (no SQL). For a cloud workspace each
  headline is one Athena query per page view through the reader role,
  about 10 MB scanned at the minimum, so $0.00005 each. A workspace with
  many cloud headlines makes the home page slower: the cards load each
  on its own, and the cap of 4 bounds the work per card.
- A headline on a local workspace is only as fresh as its last publish,
  like its dashboards (ADR-036). On a local workspace without
  `hosted.snapshot`, the hosted card shows no headline.
- A workspace that wants another workspace's data imports it again. For
  Search Console this is one more free API import per workspace per day,
  and a first run that reads the 16 months the API keeps.
- Bringing a workspace's whole board onto the hosted page is work in that
  workspace: its board becomes clavesa dashboards. Some boards use chart
  kinds clavesa does not draw yet (funnel, weekday-by-hour grid, region
  map, sparkline in a number tile). Each of those is a generic widget
  type, added when a workspace needs it, never a kind of data.
- The segment builder (ADR-037, 038) already names visitors and sessions
  in the core. This ADR does not change it; it is the one known exception
  to point 6, kept until a slice reworks it.

## Update 2026-12-21 (ADR-046)

Points 3 and 5 are superseded by [ADR-046](046-the-console.md). The home
page shows workspace health only and draws no headline widget; the
headline flag stays for a workspace's own overview and for
`clavesa dashboards headlines`. A workspace that wants another
workspace's data reads its table through the `workspace` source kind and
does not import the upstream again.
