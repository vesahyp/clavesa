---
adr: 38
title: Segments are built over any mapped visitor table, with behaviour conditions, by SQL that the server composes from a fixed grammar with bound values
date: 2026-12-06
status: Accepted
deciders: Vesa
---

# ADR 038: The segment builder, version 2

**Status**: Accepted (2026-12-06). Vesa saw the mockups: "Build it, try
to keep it simple as possible. Very busy mockup". Built slice by slice;
see "Simplicity" and "Slice 1 as built" below. The open questions were
answered by Head Jeeves (section "Answers").
When accepted, it supersedes ADR-037 points 1, 2 and 4 (the source, the
in-memory filter and where the rows come from). ADR-037 points 3, 5 and 6
(the answer, saved segments, CLI parity) stay, extended below. It makes a
deliberate exception to ADR-034 ("the hosted UI runs no SQL that a request
writes"); see point 4.

Mockups (clickable, iPhone 16 width):
[`docs/ideas/segment-builder-v2/mockup.html`](../ideas/segment-builder-v2/mockup.html),
also published as a private claude.ai artifact for Vesa.

## Context

Vesa, 2026-12-06, on ADR-037: "How does clavesa say what schema and table
to select. shouldnt there be a list of tables that qualify or then manual
choice with selecting which column is which. Its not just landings and
basic stuff. I want things like user that landed from site X and read Y
pages or did a certain action. Or whatever."

What ADR-037 cannot do:

- **The data choice is hidden.** A developer writes a sessions dataset
  (one row per session, fixed column names) and a `segments` block in a
  dashboard file. The page has no way to choose or map a table.
- **No behaviour.** A condition tests one column of a session row. There
  is no "did event E N times", no event properties, no order of events.
- **No events.** One row per session with pages joined into a string. A
  site with event tracking (ecarbrowser: `email_click`, `url_interest`,
  `equipment_star`, `sold_car`) has nothing to filter on.

The size of the data (measured 2026-12-06):

- ecarbrowser, 2026-12-05: 3,360 tracker beacons and 136 sessions in one
  day (CloudFront logs, `s3://ecarbrowser-cloudfront-logs/cloudfront/`,
  299 log files). That is about 300,000 events in 90 days.
- heineli in `web-traffic`: 214 sessions in 90 days (ADR-037).

So the volume today does **not** force SQL: 300,000 events fit in Lambda
memory. What forces it is the shape: arbitrary tables, event properties,
sequences, and sites that grow. An in-memory engine for that grammar
would be a second query engine to write and test; Athena and Trino
already are one.

Where the event data is today:

- The standard tracker pipeline (`web-tracker/`, and `fact_events` in
  monorepo `analytics/web-traffic/gold/`) makes one row per beacon with
  `event_type`, `session_id`, `canonical_user_id`, `page_path`,
  `edge_time`, `session_referrer`, `country`, `device_type`. It has **no
  column with the event's own properties** (`em`, `carId`, `brand`...);
  those stay in the raw query string.
- ecarbrowser's events are **not in any clavesa table**. Its own JS
  log parser (`scraper/src/analytics/log-parser.js`) reads the CloudFront
  logs for its daily stats. The `ecar-insights` workspace holds listings,
  not visitors.

## Decision

### 1. A segment source is a table and a column mapping

The Segments page starts with **Pick the data**: the tables of the
workspace that qualify, in three groups. Only the workspace's own
**serving databases** are listed or accepted, by the rule of ADR-034
point 5: gold by default, silver when the workspace adds it in the
"hosted" block of its `clavesa.json`, never bronze, and only gold in a
`personal_data` workspace. A mapping that names any other database, or
a table of another workspace, is refused at save and at every query.

- **Ready**: the tables of the standard tracker pipeline
  (`fact_events`, `dim_session`), found by their column set. Clavesa
  knows their mapping; nothing to set up.
- **Map columns**: any other table that has a column that can be a
  visitor or session id and a time column (`timestamp`, or `date` plus
  an optional time). Clavesa suggests roles from column names and a
  100-row sample; a person confirms.
- **Cannot make segments**: shown greyed, with the reason ("no visitor
  or session column").

Roles: **Visitor** (required unless Session is given), **Session**,
**Time** (required), **Page**, **Event name**, **Event properties**
(a `map<string,string>`, a JSON string or a URL query string), **Source
or referrer**, and any number of **Attributes** (country, device,
plan...). A role unlocks the condition kinds that need it.

The mapping is a small JSON file, `segments/sources/<name>.json`: in the
workspace repo when made on the Mac (`clavesa ui` or `clavesa segments
map`), and in the hosted data bucket under the `segments/<workspace>/`
prefix that ADR-037 already allows when an admin makes it on the hosted
UI. Viewers cannot map. Every role names a column that exists in the
table's current schema; the server checks this at every query, not only
at save. A database, table or column name must match `[A-Za-z0-9_]+`;
a name with any other character cannot be mapped (the page says so).

### 2. Conditions are a fixed grammar over events

A segment is `{"v": 2, "scope": "visitors"|"sessions", "match":
"all"|"any", "conditions": [...]}`. A condition is a leaf or a group;
groups nest at most two levels; any leaf or group can be negated
(`"not": true`). Leaf kinds:

| Kind | Needs | Means |
|---|---|---|
| `attr` | the attribute | `field` is / is not / contains / starts with one of `values` |
| `came_from` | Source or referrer | the first event of the visitor (or session) came from one of `values` |
| `pages` | Page | at least `n` page views, optionally of pages that match `pattern` (a prefix or a glob, `*` only) |
| `event` | Event name | event `name` at least `n` times, optionally with `props`: a list of `{key, op, values}` |
| `sequence` | Event name or Page, Time | 2 or 3 steps (each a page pattern or an event with props) in that order, optionally within `window` (1 h, 1 d, 7 d, 30 d) |
| `visits` | Session | the visitor's sessions in the range, at least or at most `n` |

Scope `visitors` evaluates every leaf over the visitor's events in the
whole date range; `sessions` evaluates it inside one session. The
example "came from Google, read 3 or more car pages, and opened an alert
email" is `came_from ["Google"]`, `pages {n: 3, pattern: "/auto/*"}`,
`event {name: "email_click", n: 1}`, scope `visitors`.

Limits per request: 12 leaves (A and B together), 3 steps per sequence,
500 values, a date range of at most 400 days, 64 KB body.

ADR-037 definitions (v1) read as v2: each v1 field becomes an `attr`
leaf, `page` a `pages {n: 1, pattern}` leaf, `visits` a `visits` leaf.

### 3. One query answers every combination

The server turns the **leaves** (not the combination) into one SQL
query, the **combination query**. It returns, per combination of leaf
results that occurs in the data, the number of visitors (or sessions).
It has no day column:

```sql
WITH e AS (
  SELECT "<visitor>" AS v, "<time>" AS t, "<page>" AS p, "<event>" AS n, "<props>" AS q
  FROM "<db>"."<table>" WHERE "<time>" >= ? AND "<time>" < ?),
f AS (
  SELECT v,
    count_if(p LIKE ? ESCAPE '\') >= ?           AS l1,   -- pages
    count_if(n = ? AND element_at(q, ?) IN (?)) >= ? AS l2,  -- event
    ...
  FROM e GROUP BY v)
SELECT l1, l2, ..., count(*) AS visitors FROM f GROUP BY l1, l2, ...
```

Identifiers come only from the mapping, checked against the live schema
and the `[A-Za-z0-9_]+` rule, then quoted; every value (dates, patterns,
names, numbers) is a bound parameter: Athena `StartQueryExecution` with
`ExecutionParameters` (positional `?`), not a named prepared statement,
because prepared statements are shared state in the workgroup; Trino
parameters on the Mac. No text from a request is ever concatenated into
SQL. A `sequence` leaf uses a window
function over the visitor's events ordered by time (the last time step 1
happened before each step 2, then the window check).

The answer has at most 2^12 rows and in practice tens. From it the
browser computes, **with no new query**: the size of A and B under any
AND, OR and NOT arrangement of the same leaves, each condition's size
"alone", the narrowing bars (the funnel in the mockup), and the overlap
of A and B. Only a new or changed leaf needs the server.

The **detail query** gives what depends on the arrangement: the trend
per day (or per week past 120 days) and the follow-up figures of point
6, for the final A and B only, so it has at most 2 x 400 day rows. It
runs after the debounce only while the trend or the figures are on
screen (the Size and Compare views, or the chart scrolled into view),
and is cached by the hash of the whole definition.

### 4. Where the query runs

- **Cloud workspace**: Athena in the workspace's hosted workgroup
  (ADR-034), which keeps its `BytesScannedCutoffPerQuery` (1 GiB) and
  the 30 s limit.
- **Local workspace** (the table lives on the Mac): at the end of each
  run the Mac publishes a **segment extract** to the hosted data bucket:
  90 days, Parquet, partitioned by day and by `bucket` (the first byte of
  the keyed visitor id, modulo 10). A Glue table in the hosted account
  points at it; the same SQL runs on it in the hosted workgroup. This
  replaces ADR-037's session rows in the snapshot. The extract writer
  enforces these rules on every mapped column; a mapping cannot turn
  them off:
  - **Visitor and session ids**: a keyed HMAC-SHA256 with the
    per-workspace secret, which is kept on the Mac and is never
    published. The hosted side needs only equality, never the secret.
  - **IP and user agent**: a column mapped to either, or whose name or
    values look like one (an IPv4 or IPv6 address, a `Mozilla/` string),
    is dropped, and the run log says which.
  - **Referrer and source**: the host only (`www.google.com`), no path
    and no query string.
  - **Page**: the path only; the query string and the fragment are cut.
  - **Event properties**: only keys on the workspace's allowlist
    (`segments.props_allow` in `clavesa.json`, empty by default) are
    kept. A value can be personal data (`em` may hold an email address),
    so nothing passes until the owner names the key.
- **`clavesa ui` on the Mac**: the same SQL on the local warehouse.

**The ADR-034 exception.** This is SQL that a request causes, which
ADR-034 ruled out. It is allowed for segment queries only, and only in
this form: SQL composed by the server from the grammar of point 2,
values as bound parameters, identifiers from the allow-list of the
mapping checked against the live schema, scoped to the one workspace
(its own workgroup, catalog and serving databases, point 1). It takes
the other guards of ADR-034 point 5: a per-workspace daily scan budget
kept by the Lambda (a query that would pass it is refused and the page
says so), one query at a time per user, and an audit line per query
(who, when, workspace, bytes, SQL hash) in the hosted bucket. Every
other hosted path keeps ADR-034 as written. The exception is narrow on
purpose: one compiler, one grammar, identifiers from a checked
allowlist, values bound, a read-only workgroup with a scan cut-off, and
a fuzz test that feeds hostile values to every leaf kind. The SQL text
may change only with the shape of the request (the leaf kinds, which
optional parts are set, and the number of values in each `IN` list),
never with the content of a value.

### 5. How edits stay fast

1. **Debounce**: the page asks 600 ms after the last change to a leaf.
   A change to AND, OR, NOT, the order, or Compare asks nothing (point 3).
2. **One in flight**: a newer request for the same user and source stops
   the older Athena query (`StopQueryExecution`).
3. **Cache**, keyed by a hash of source, mapping version, data version
   (the table's last commit, or the extract's run id), range and the
   sorted leaves: Lambda memory for 10 minutes, then S3
   (`segments/<workspace>/cache/<hash>.json`) until the data version
   changes, then Athena query result reuse (60 minutes) as the last layer.
   Removing a condition and adding it back costs nothing.
4. **Sampling, only where it saves bytes**: Parquet is read whole, so a
   `WHERE` on a hash saves no scan on an ordinary table. Only the segment
   extract can sample, because it is partitioned by visitor bucket. The
   extract's manifest gives its bytes per day and bucket, so the server
   knows the scan before it asks. When the range is over 512 MiB, half
   the 1 GiB cut-off, the query reads 1 bucket in 10 and the page says
   "about N, plus or minus E%", where E is the 95% interval of a
   proportion: 1.96 x sqrt((1 - p) / (p x n)), n the sampled visitors.
   If even one bucket is over 512 MiB, the page asks for a shorter range.
   Cloud tables are not sampled; the scan cut-off stops a query that is
   too large and the page says so.

### 6. The answer, saved segments, CLI

As ADR-037 points 3, 5 and 6, plus: the answer carries `exact` or
`sampled` with the error, the bytes scanned and the cost of the query, and
the follow-up figures per segment (came back within 7 days, pages per
session, the top events) from the detail query of point 3. Saved
segments store v2 definitions, per event source, as
`{name, v: 2, segment, scope}` in `segments/<workspace>/events-<source>.json`
(the Mac: `.clavesa/segments/events-<source>.json`); v1 files per
dashboard stay readable as they are. `clavesa
segments map|tables` are added for CLI parity.

## Consequences

**Positive**

- Any table with visitors can make segments, chosen and mapped on the
  page; no dashboard block, no developer.
- Behaviour conditions: events with properties, counts, page patterns,
  order with a time window, nested AND/OR/NOT.
- One engine. The SQL scales with the warehouse, not with Lambda memory.
- Most edits cost nothing and answer at once (point 3).

**Negative and costs**

- **Cost per query** (a new or changed leaf, not cached): Athena 5.00 USD
  per TB scanned in eu-north-1 with a 10 MB minimum per query (ADR-037,
  AWS Price List `EUN1-DataScannedInTB`). ecarbrowser's 90 days is about
  300,000 events, about 10 MB in the mapped columns, so **0.00005 USD**.
  The Lambda (arm64, 512 MB) waits about 3 s: 1.5 GB-s at 0.0000133334
  USD per GB-s (AWS Price List `EUN1-Lambda-GB-Second-ARM`, 2026-12-06)
  = 0.00002 USD. **About 0.00007 USD per query.**
- **Cost per edit**: the sizes cost 0 for a change of AND, OR, NOT,
  order or Compare, and for any leaf set already asked (cache); 0.00007
  USD for a new leaf. The trend and the follow-up figures depend on the
  arrangement, so while they are on screen every edit not yet cached
  also runs the detail query: 0.00007 USD more, 0.00014 USD for that
  edit. A 40-edit session with 15 new leaves costs about 0.001 USD with
  the trend off screen, and at most about 0.003 USD with it always on
  screen. The worst case is the 1 GiB cut-off: 0.0049 USD per query.
  The daily scan budget caps the total per workspace.
- **Latency**: a new leaf answers in 1 to 3 s (Athena), against
  milliseconds in ADR-037. The size bar shows the last answer greyed
  until the new one lands.
- **Generated SQL on the hosted side.** It is a new attack surface that
  ADR-034 avoided. Point 4 lists the guards; they must exist before this
  ships.
- **The extract is a copy** of a local workspace's visitor events
  outside the Mac (keyed HMAC ids with the per-workspace secret on the
  Mac, referrer and source host only, page paths without query strings,
  allow-listed properties only, no IP, no user agent). Losing the secret
  breaks the link between old and new extracts; it is in the move
  bundle like other Mac state.
- **Property allowlist work**: an owner must name each property key
  before it can be used in a local workspace's segments.
- **IAM, later, at build time**: the hosted Lambda needs Glue and Athena
  on the extract's database and S3 read on the extract prefix; the
  publisher role needs S3 write on it. Each goes through the admin role
  with its own "The IAM change, and why" section. None is made now.
- **ecarbrowser needs data first**: its events are in no clavesa table
  yet. The `ecarbrowser-traffic` workspace is being built (2026-12-06,
  another session) and its `fact_events` gets a `props` column; the
  example segment can run on real data after that.
- Two ADR-037 parts are thrown away when this is built: the in-memory
  evaluator and the session rows in the snapshot.

## Simplicity (2026-12-06)

The mockups are the design space, not the page. The page is one screen:

- No data picker when the workspace has one Ready source; a small
  "Data: <site>" link opens a choice only when there is one.
- The size is one big number with its share and one small trend line.
  No funnel bars, no "alone" counts, no exact or sampled tag, no cost
  or timing text, no explanatory paragraphs.
- Each condition is one plain sentence with tappable values. "Add a
  condition" offers four kinds in slice 1: Came from, Read pages, Did an
  event, Device or country. The join word between conditions ("and" or
  "or") is tappable.
- Compare is one toggle; B starts as a copy of A.

## Slice 1 as built (2026-12-06)

- **Ready tables are found by name**: `fact_events` (monorepo
  web-traffic, ecarbrowser-traffic; with or without `props`) and
  `events_typed` (the clavesa.dev site). Each is read with fixed SQL
  (`internal/service/segment_events.go`), one source per site.
- **Mac workspaces are evaluated in memory, not by Athena.** Both target
  workspaces (site-traffic, ecarbrowser-traffic) are local-warehouse
  workspaces with no Glue tables, so point 4's Athena path would need the
  extract, a Glue table and new IAM first. Slice 1 takes ADR-037's path
  with events in place of sessions: the Mac applies the extract rules of
  point 4 (HMAC ids with the secret in
  `~/.config/clavesa/segment-keys/<workspace>`, referrer host only, page
  path only, props only from `segments.props_allow`, no IP or user
  agent), publishes the rows in its snapshot (`snapshot.events`, at most
  200,000 events of 90 days per table, stripped from the served
  summary), and the Lambda evaluates them in memory. No IAM change. The
  grammar-composed SQL of points 3 and 4 stays the path for cloud
  workspaces and for a source past the cap.
- **Grammar subset**: flat conditions, all or any, `not` in the API but
  not on the page; scope `visitors` (the API takes `sessions`). Saved
  segments are not on the slice 1 page.
- **Opt-in**: a workspace has event sources only with a `"segments"`
  key in `clavesa.json` (`{}`, or with `props_allow`). A hosted UI from
  before slice 1 does not strip `snapshot.events` from the summary it
  serves, so the key is added only after the new Lambda is live.
- **Size**: the extract is packed in the summary JSON (a string
  dictionary, rows of indexes, times as differences; 21,632 events are
  about 0.7 MB). At the 2 MB cap the oldest events go first, before any
  dashboard widget, and the source is marked truncated; the page then
  says "Data from <day>". The extract is built after the dashboards.
- **Meaning**: a unit's source is that of its first session in the
  range. A page read is a pageview, or a session_start in a session with
  no pageview. Days are in the workspace's time zone, as on its
  dashboards. 12 conditions in A and B together. The page sends `days`;
  the server counts back from the newest day of the data.
- **Cost**: no Athena; Lambda time of a few ms per evaluation.

## Build order

All of Vesa's asks stay in the design; they ship as slices, each usable
on its own and committed at its boundary:

1. **Ready sources**: `fact_events` with its `props` column (cloud and
   `clavesa ui`), the grammar without `sequence`, the combination and
   detail queries, the ADR-034 guards (budget, audit line, fuzz test).
2. **Column mapping on the phone**: Pick the data, Map columns, the
   mapping files, the serving-database rule.
3. **The segment extract** for local workspaces, with its enforcement
   rules, sampling and the IAM change it needs.
4. **Sequences** (`sequence` leaves). Built 2026-12-09 with the narrowing steps; see the update at the end.

## Answers (Head Jeeves, 2026-12-06)

1. **SQL on the hosted side:** yes, as the ADR-034 exception in point 4:
   composed from the fixed grammar, values bound, identifiers allow-listed.
2. **The extract:** yes, with visitor ids as a keyed HMAC with the
   per-workspace secret on the Mac, never published; the referrer as
   host only; no IP, no user agent (point 4).
3. **Mapping on the phone:** yes, admins map columns on the hosted UI
   too; phone first (point 1). Viewers cannot map.
4. **ecarbrowser events:** the `ecarbrowser-traffic` workspace is being
   built, and its `fact_events` gets a `props` column (all non-standard
   query keys). The standard tracker pipeline gets the same column for
   every site.
5. **Scope:** visitors over the whole range by default; sessions as the
   option (point 2).
6. **No minimum count.** Workspace viewers are insiders (Vesa's rule), so
   they see every count, as in ADR-037. The workspace boundary stays
   strict: a viewer of one workspace never reaches another's sources,
   mappings, extracts or cache entries.

Still open: Vesa's review of the mockups, before any build.

## Update (2026-12-07): the data choice, as built

Point 1 is built for local workspaces. What differs from the text above:

- **Where the mappings are.** One document per workspace,
  `segments/<workspace>/sources/mappings.json` in the hosted data bucket
  (the Mac: `.clavesa/segments/sources/mappings.json`). It is one
  document because the hosted Lambda may only Get and Put the prefix: a
  delete is a conditional rewrite, as for saved segments. Saved v2
  segments are at `segments/<workspace>/events/<source>.json`. A
  dashboard slug has no "/", so no v1 route reaches either.
- **How a mapping made on the phone takes effect.** The hosted side
  never reads a local workspace's tables. The Mac reads the hosted
  mappings with its own AWS identity (the nightly run's profile
  `personal`, which may read the data bucket) when it builds the
  extracts, and the newer mapping of a table wins. The publisher role
  is not changed. The mapped table's data is on the phone after the
  next Mac run, and the page says so.
- **Which tables are listed.** No workspace marks its serving (gold or
  silver) databases yet, so every table except the workspace's system
  tables is listed. What keeps raw data off the hosted side is the
  extract: keyed visitor and session ids, the referrer as host only,
  the page as path only, and no other column. A mapped table has no
  country, device or props.
- **What qualifies.** A time column (timestamp or date) and an id
  column: text named like an id (id, user, visitor, session), or a
  whole number with "id" in its name. Roles: Visitor, Session, Time,
  Page, Referrer, Event name. Visitor or Session, and Time, are
  required; with no Session a session is one visitor's day, and with no
  Event name every row is a page view. The tracker's own beacons (web
  vitals, scroll, session_end) are left out, as for a Ready table. A
  mapped table has no bot filter.
- **Who maps.** Admins (group `all`); viewers see the tables and the
  chosen columns (Head Jeeves, 2026-12-07).

## Update (2026-12-07): the segment is the subject

Vesa, on the page as built: "The what all visitors did is a bit
distracting and the whole segmentation part is lost." Three changes
replace the size, the sentences and the chart of "Simplicity" above:

- **A summary bar** at the top says the segment in plain words and its
  size: "Visitors who came from Google and read at least 3 pages: 2 of
  19 (11%)". It stays in view while the page scrolls.
- **Conditions are chips** under it. A tap on a chip opens its sentence
  with the tappable values, Remove and Done; "Add condition" is the
  last chip. The join word between chips stays tappable.
- **The chart shows the segment.** All visitors are hidden until
  "Compare with all visitors", then a thin grey line behind the bars.
  A line that is always there sets the y axis by all visitors and
  squeezes a small segment to the floor. With no conditions the chart
  shows all visitors.

New and returning visitors and the breakdown bars were already counted
over the segment's visitors only. On a workspace with no event source an
admin gets "Choose a table", the same data choice as above; viewers see
the message only.


## Update (2026-12-08): every table can be chosen

Vesa (2026-12-08): in Choose a table, every table of the workspace can be
chosen. This replaces the "Map columns" and "Cannot make segments"
groups of point 1:

- The guess from the column names only pre-fills the roles. It never
  blocks a table. Where it finds no visitor or session column, or no time
  column, a short note under the table name says so ("no visitor column
  found, choose one"). There is no fold of unusable tables.
- An admin picks any column of the table for each role. The server
  accepts any column of the table: each name must be a column of that
  table in the workspace's catalog and consist of letters, digits and `_`
  only. The extract casts each role (`CAST(.. AS STRING)`, the time
  `CAST(.. AS TIMESTAMP)`), so a column whose values do not convert gives
  no rows; it does not fail the run.
- Still refused: a table outside the workspace's catalog, a system table,
  and a table or column whose name has other characters (the extract SQL
  takes no quoted identifiers). Visitor or Session, and Time, are still
  needed to save.

## Update (2026-12-08): the conditions can be scoped in time

Vesa (2026-12-08): "Rules should allow actions within session or
timeframe." A segment takes `within`: absent (any time in the range, as
before), `session`, `1d`, `7d` or `30d`. It is one value for the whole
segment, shown as a When chip after the conditions and at the end of the
summary sentence.

- **`session`**: the visitor is in the segment when one of its sessions
  in the range meets the conditions on that session's events alone. A
  `came_from` condition then tests that session's source.
- **`1d`, `7d`, `30d`**: the conditions are tested on the visitor's
  events from its first event in the range up to (not including) that
  first event plus the window. A visitor whose first visit was before
  the range starts its window at its first event in the range.
- The size, the chart, new and returning, and the breakdown still count
  the visitor's whole activity in the range; `within` only decides who
  is in the segment.
- **No session column**: a mapped table with no Session role has a
  session that is one visitor's day. Its extract carries `no_session`,
  the source list says `sessions: false`, the page offers only the time
  windows, and the server refuses `session` at query and at save.
- It is evaluated in memory, as the rest of slice 1. On the SQL path of
  point 3, `session` is the same leaves grouped by visitor and session
  first, and a window is a `WHERE t < t0 + interval` with `t0` the
  visitor's first time; neither needs a new kind of query.


## Update (2026-12-09): narrowing steps and sequences, as built

Vesa (2026-12-09), on three mockups of how to pick conditions: "Ok,
still lets build C". Mockup C shows the conditions as a column of
narrowing steps; it was said to wait for sequences, so slice 4 (the
`sequence` leaf) ships with it. Mockups: the private claude.ai artifact
"Segment condition browsing" (3S6vcomiAKb3DizfZhCdxx).

**The page.** The chips of segment A are replaced by a column. It starts
with All visitors; each condition is a row with its bar (a share of all
visitors), its count, its share of the row before, "Alone: N" (the
condition by itself) and "removes N" (the row before minus this row; with
"or", "adds N"). Tap a row to edit it. "Add a step" opens a bottom sheet
that lists what could come next, largest first, each with the number of
the segment's visitors it keeps and a bar, before any tap; under the list
the four kinds stay for a condition that is not listed. Segment B keeps
the chips. The When chip, Save, Compare with all visitors and the saved
list are as before.

**In this order.** A switch under the column, shown when 2 or 3 of the
conditions are page reads or events (a NOT condition is never a step).
On, those conditions become one `sequence` condition, last, in their
order; the other conditions (came from, device or country) stay before
it as AND. The column then shows the steps numbered, joined by "then",
and is a funnel: row k is the visitors who did steps 1 to k in order.
"At least N" of a page or an event becomes one occurrence. The When chip
then belongs to the steps: any time, in the same session, or within 1
hour, 1 day, 7 days or 30 days from step 1 to the last step. Off, the
steps become plain conditions again. With steps in order the sheet lists
next steps, each counted in order and in the steps' When.

**The leaf.** `{"kind": "sequence", "steps": [...], "window": "1h"|"1d"|
"7d"|"30d", "scope": "session"}`, window and scope optional. A step is
`{"kind": "pages", "pattern": "/x/*"}` (no pattern: any page) or
`{"kind": "event", "name": "e", "prop": "k", "values": ["v"]}`. 2 or 3
steps; a sequence counts as one of the 12 conditions, and its values
count to the 500. Meaning: events in time order (ties in extract order);
each step is a later event than the step before; with a window the last
step is at most that long after step 1, where step 1 is the latest one
before step 2 (and so on), the rule of point 3; with scope `session`
all steps are in one session. A table with no session column refuses the
session scope, at query and at save, as for the When chip.

**The answer.** Each segment carries `steps`: one row per condition, a
sequence one row per step, each `{visitors, alone}`; a step's "alone" is
that step at any time. A request with `"next": true` gets `next` on the
first segment: the 40 commonest candidates among the segment's visitors
(came from, a page folder, read 2, 3 or 5 pages, an event, a device, a
country; with steps in order, a page folder or an event as the next
step), each counted exactly as the segment with it added, at most 30,
largest first. A plain candidate that keeps every visitor narrows nothing
and is left out. All in memory, in the Lambda, over the snapshot extract:
on omatienoo-traffic (12,000 events) a query with steps and candidates
answers in about 25 ms.

**The SQL path of point 3 is not built.** No grammar-to-SQL compiler
exists yet; every workspace with segments today is a local workspace
evaluated in memory. When it is built, the sequence leaf and the steps
follow the shape below, so the two paths keep one meaning:

- Each step k is a boolean column on the event CTE `e` (`s1`, `s2`, `s3`).
- The latest step-1 time before each event: `max(CASE WHEN s1 THEN t END)
  OVER (PARTITION BY v ORDER BY t, rn ROWS BETWEEN UNBOUNDED PRECEDING AND
  1 PRECEDING)` as `a1`; for step 2 events with `a1` not null (and `t - a1
  <= window`), the same max of `a1` gives `a2` for step 3. Scope session
  adds the session to the partition.
- Each prefix of the sequence is its own leaf column (`count_if(s2 AND a1
  IS NOT NULL AND t - a1 <= ?) > 0`), so the combination query gives the
  funnel rows, and the "alone" rows, with no new query.
- The candidates of the sheet are one GROUP BY over the segment's
  visitors per candidate kind; with steps in order, over the events after
  the last step's time. Neither is in the combination query.

The in-memory engine is checked against an independent count:
`make hosted-segment-steps-check` writes each funnel the page showed, and
`make segment-steps-reference` counts the same funnels in Python on the
published extracts with another method (every start, then the earliest
match of each step).

## Update (2026-12-09): event properties, as built

Vesa approved mockups A and B (the private claude.ai artifact "Event
properties in steps", Qu81KoamyWU1nn7YFBNeSF): build A and B first,
then C.

**The data.** A mapping has a seventh role, **Properties**: a
`map<string,string>` or struct column (the extract writes it with
`to_json`), or a string column holding a JSON object or a URL query
string (the Mac parses it; a query string keeps the first value of each
key). The column must be a map, a struct or a string, checked at save
and at every build. Only the keys of `clavesa.json`
`segments.props_allow` reach the extract, as for a Ready table; with no
allow list, none. omatienoo-traffic maps `traffic.events.q` and allows
the action keys `name`, `method`, `sel`, `from`, `action`, `id`, `on`
and `base`, never `uid` or `sid`, which are in the same map.

**The filters (B).** An `event` leaf and an event step of a `sequence`
take `props`: a list of `{key, op, values}`, at most 5, all of which one
event must pass. Operators: `is` (one of `values`), `is_not` (none of
them, or the key not set), `contains`, `not_contains` (also true when the
key is not set), `starts_with`, `matches` (one RE2 regular expression,
at most 100 characters, and at most one `matches` filter in a request, both checked at the request), `set`, `not_set` (no
values). Comparisons are case sensitive, as SQL `LIKE` is. Values count
to the 500 of a request. The older `prop` + `values` (one "is one of"
filter) is still read as the first filter, so saved segments open as
before; the page writes only `props`. The stored form names no engine:
`segments.PropFilterSQL` gives each operator's Trino/Athena predicate
over the `q` map, every key and value bound as `?`:

| op | SQL |
|---|---|
| is | `element_at(q, ?) IN (?, ...)` |
| is_not | `(element_at(q, ?) IS NULL OR element_at(q, ?) NOT IN (?, ...))` |
| contains | `(element_at(q, ?) LIKE ? ESCAPE '\' OR ...)`, value `%v%` |
| not_contains | `(element_at(q, ?) IS NULL OR NOT (... LIKE ...))` |
| starts_with | `(element_at(q, ?) LIKE ? ESCAPE '\' OR ...)`, value `v%` |
| matches | `regexp_like(element_at(q, ?), ?)` |
| set / not_set | `element_at(q, ?) IS NOT NULL` / `IS NULL` |

`%`, `_` and `\` in a value are escaped with `\`. Java's and Go's
regular expressions differ at the edges; the SQL path will validate a
pattern against the engine it runs on.

**The drill (A).** A request with `"values": {"name": "screen"}` gets
`values` on the first segment: `any` (the event with no filter) and, per
property key of that event among the segment's visitors (the key most
visitors carry first), its 20 commonest values, each a candidate with
one `is` filter counted exactly as the segment with it added, largest
first; at most 80 counts per drill. In an ordered segment the candidates
are next steps. In the sheet, an event that has properties gets a ›,
which opens the values with a tab per key, "Any screen" first, and a
search box above 8 values. An event with properties stays in the sheet
even when it narrows nothing (after "screen where name is signin",
"Did screen" keeps everyone, and its value "map" still narrows).

**Where they show.** A step's sentence carries its filters: "Did screen
where name is signin". Tapping the row opens the sentence with a chip
per filter and "+ where": property, operator, then values from a list
with counts for "is one of" and "is not one of", else text. All in
memory in the Lambda, as before.

**The split (C).** An event condition or an event step takes `"split":
"<key>"`, at most one per segment (refused at the request otherwise).
The row's answer then carries `split`: per value of that key on the
events that match this step among the row's visitors (the 20 commonest),
`{value, visitors, last}`: the row counted with the step narrowed to
that value, and of those the visitors who reach the last row. A visitor
whose events at this step carry two values counts under both, as
PostHog's "value at this step" does; the page says so when the values
add up to more than the row. In memory, one more pass per value. On the
later SQL path a split is one more leaf per value, the step's predicate
with `element_at(q, ?) = ?`, so the combination query gives it with no
new query shape.

**Run safety (review, 2026-12-09).** In memory, a request is bounded by
its deadline (SegmentQueryTimeout, 20 s): every count checks it at each
visitor, also in the drill, the next list and the split, and a request
past it ends with "the segments took longer than 20s". A `matches`
pattern is compiled once per request (Go's RE2, which does not
backtrack), is at most 100 characters, and a request has at most one.

**Rules for the Athena translator** (review findings 2 and 3; nothing
uses PropFilterSQL yet):

1. Athena's `regexp_like` is Java regex, which backtracks: a pattern
   like `^(a|aa|aaa)*...$` can run for minutes per row. The translator
   must either refuse patterns with nested or alternated quantifiers
   (a quantified group that itself holds a quantifier or an
   alternation), or keep `matches` out of SQL and evaluate it in
   memory on the rows the other filters return. The 100-character cap
   and one-per-request limit stay in both cases.
2. PropFilterSQL writes its column argument (`q`) into the SQL text.
   It must stay a constant from the mapping, never a value from a
   request; the function's comment says so. Values and keys are always
   bound with `?`.

## Update (2026-12-10): cloud workspaces, as built

Head Jeeves (2026-12-10) chose a fixed query over the grammar-to-SQL
compiler of points 3 and 4: every page feature (steps, the Add a step
counts, property values, the split) exists only in the in-memory
engine, and the compiler would need its own SQL for each of them.

**The path.** The hosted Lambda reads a cloud workspace's Ready table
(`fact_events`, found in the workspace's own catalog listing, never a
system database) through Athena, with one fixed Trino query per table
(`service.readyAthenaSQL`): the last 90 days, the noise events left
out, at most 200,000 rows. The SQL text holds no value of a request:
only the database name from the catalog, checked against
`[A-Za-z0-9_]+` and quoted. The rows get the extract rules of point 4
(ids keyed, with a random key of the Lambda process since the Lambda
needs only equality; referrer host only; page path only; props only
from `segments.props_allow`, and the props column is not selected
when the list is empty). The in-memory engine counts them, so a cloud
and a local workspace answer the same request the same way. A cloud
workspace needs no `"segments"` key: that opt-in exists because an old
hosted UI served the snapshot's events, and a cloud workspace has no
snapshot.

A page path that arrives encoded whole (`%2Fyhteystiedot%2F`, the
monorepo web-traffic `fact_events`) is decoded before the path is cut,
on both paths.

**The guards** (`internal/hosted/segment_athena.go`):

- **Scan budget**: 2 GiB billed per workspace per UTC day, kept in
  `segments/<ws>/athena/budget/<day>.json` in the hosted data bucket
  (conditional writes). A load starts only while the day is under it,
  else the page says the budget is used up. One load scans at most the
  workgroup's 1 GiB cut-off. A broken budget object counts as used up.
- **Audit line**: one object per query in
  `segments/<ws>/athena/audit/<day>/`: who (the Cognito user), when,
  workspace, query id, state, bytes scanned and billed, result reused,
  SHA-256 of the SQL.
- **One query at a time per workspace**, across Lambda instances: a
  lease object (`segments/<ws>/athena/lease.json`, conditional writes)
  is held while the query runs. A load that finds it held waits up to
  15 s, then its query gets the result Athena reuses (60 minutes, in
  one workgroup). The rows are kept 10 minutes per instance, the parsed
  events only. A request that goes away does not stop a started load.
- **Failures count**: a query past 25 s is stopped, and a failed or
  stopped query gets its audit line and its bytes in the budget, written
  on a context of their own. After a failed load the instance starts no
  new one for a minute. The admin view runs in the admin workgroup, so
  it has its own result reuse.
- **Fail closed**: no data store for the budget and the audit, no
  query.
- **Fuzz tests** (`make fuzz-segments`): raw bodies through POST
  /segments/query, and hostile values in every leaf kind, NOT, the
  drill, the next list and the split, must never change the SQL that
  reaches Athena, and no answer may carry an id, a page's query string
  or a property outside `props_allow` (the rows hold all of them); a
  catalog name may change only its quoted self.

The props-operator SQL of `segments.PropFilterSQL` and the translator
rules above stay for a later compiler; no request text reaches Athena
now, so the `regexp_like` rule does not apply (a `matches` filter runs
in Go's RE2).

**Cost.** heineli's 90 days scan about 160 KB, billed as the 10 MB
minimum: 0.00005 USD per load at 5 USD per TB, at most one load per
Lambda instance per 10 minutes and mostly none in the hour of result
reuse. Edits cost no Athena.

**Limits.** Mapped tables (point 1) of a cloud workspace are not read
yet. A source past 50,000 events in 90 days is cut to the newest and
the page says "Data from <day>"; past that the grammar-to-SQL compiler
is the path.

## Update (2026-12-13): every property key passes

The property allowlist (`segments.props_allow`, "Event properties" under
the extract rules, and the same rule for mapped tables under "event
properties, as built") is replaced by
[ADR-039](039-segment-props-all-keys.md): every key reaches the
extract, with no allowlist and no value redaction. A property whose
value equals the row's own raw visitor or session id is dropped, so the
keyed ids stay keyed. The other points of this ADR hold.
