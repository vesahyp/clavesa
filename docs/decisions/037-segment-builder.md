---
adr: 37
title: Segments are filtered on the server from a deployed sessions dataset; no condition from a request reaches SQL
date: 2026-12-06
status: Proposed
deciders: Vesa
---

# ADR 037: The segment builder

**Status**: Proposed (2026-12-06). Builds on ADR-021 (dashboards as code),
ADR-034 (the hosted UI runs only deployed SQL) and ADR-036 (local
snapshots). Takes the place of ADR-034 point 5 for this one use; ad-hoc
query (parity slice 7) stays as planned there.

## Context

Vesa wants to see segment possibilities and check segment sizes before he
commits to them: pick conditions over the traffic data (source, landing
page, page visited, country, device, browser, new or returning, number of
visits, date range), combine them with AND/OR, and see at once how many
visitors and sessions match, per day, and two segments side by side. It
must work on the phone, on the hosted UI.

The hosted UI runs no SQL that a request writes (ADR-034). Seven of the
eleven hosted workspaces keep their data on the Mac and run no SQL on the
hosted side at all (ADR-036). The heineli site in `web-traffic` has 214
sessions in 90 days (Athena, 2026-12-06, 62 KB scanned); the
site-traffic workspaces are of the same order.

A structured definition turned into SQL per change would work for cloud
workspaces only, would cost one Athena round trip (1 to 3 s) per change,
and would put request values into SQL text. It cannot work for a local
workspace on the phone.

## Decision

1. **A segment source is a dataset of a dashboard.** A dashboard spec
   gets an optional block `"segments": {"dataset": "<name>"}`. The named
   dataset returns one row per session with these columns, by name:
   `session_id`, `visitor_id`, `day` (`yyyy-mm-dd`), `landing_page`,
   `referrer`, `source`, `country`, `device`, `browser`, and `pages` (the
   session's distinct page paths, joined by one space). Only `session_id`,
   `visitor_id` and `day` are required. The workspace owner writes this
   SQL on the Mac like any widget SQL; it is deployed, translated and
   matched exactly as ADR-034 says. `visitor_id` should be a hash, never
   an IP.
2. **The server filters, in memory.** `POST /segments/query` takes a
   dashboard slug, a date range, at most 2 segment definitions (A and B)
   and `"saved": true` to add the dashboard's saved segments. The
   server runs the deployed sessions dataset as it is (no placeholder
   from the request), keeps the rows for 10 minutes per workspace
   process (one read at a time per source, so two requests at once run
   it once), and evaluates every definition in Go, at most 20 s. A definition is JSON:
   `{"match": "all"|"any", "conditions": [...]}`, where a condition is
   `{"field", "op", "values"}` or a group of such conditions (one level).
   The fields are the fixed list above plus two the server derives:
   `visitor_type` (`new` for a visitor's earliest session in the
   dataset, by day and then session id, else `returning`; the dataset
   keeps a window, so this is new in that window) and `visits` (the visitor's sessions in the range).
   Ops: `is`, `is_not`, `contains`, `not_contains`, `starts_with` for
   text (any of the values), `gte` and `lte` for `visits`. `page`
   matches any page of the session. Unknown fields or ops are a 400.
   Limits: 30 conditions per segment, 50 values of 200 characters per
   condition, 500 values in a request (saved segments included), 64 KB
   body. The work grows with sessions x pages x values, so the cap on
   values is per request.
3. **The answer.** Sessions and visitors of all and of each segment, per
   day; for detail requests the top landing pages, pages, sources and
   countries of each segment; and the common values of each field for the
   pickers. The viewers of the workspace (ADR-035) see the counts; there
   is no minimum segment size. They do not get the rows: the read-only
   `POST /dashboards/query` refuses the segment source dataset, the
   snapshot keeps its rows apart from the widget results
   (`snapshot.segments`), and the hosted server drops them from the
   summary it serves.
4. **Where the rows come from.**
   - Cloud workspace: the deployed query path of ADR-034 (Trino from the
     tree copy, the hosted workgroup with its 1 GiB per-query cut-off and
     30 s limit). The Athena read now pages past 1000 rows; the dataset
     is capped at 50,000 sessions and the page says so when the cap is
     hit.
   - Local workspace: the Mac publishes the sessions dataset's rows in
     the snapshot (ADR-036), up to 20,000 rows. This changes ADR-036
     point 2 for this dataset only: one row per session, with the fields
     above and a hashed visitor id, no IP and no user agent. It is
     published only when the owner adds a `segments` block to a
     dashboard of a workspace with `--snapshot` on.
   - `clavesa ui` on the Mac: the same service call, on the local
     warehouse.
5. **Saved segments** are `{name, definition}` lists per dashboard. On the
   Mac they are `.clavesa/segments/<dashboard>.json` in the workspace (a
   file in the repo, like a dashboard). On the hosted UI they are
   `segments/<workspace>/<dashboard>.json` in the hosted data bucket; the
   Lambda may write that prefix and nothing else new. `POST
   /segments/saved` is the third POST the read-only guard lets through.
   It writes no workspace file and no table: `clavesa ui --read-only` on
   the Mac, which has no hosted store, answers 405. A write is
   conditional (S3 `If-Match` on the version read, or `If-None-Match`
   for a new list, one retry), so two saves at once do not lose one. A
   list is at most 50 segments, 32 KB and 500 values, so it always reads
   back whole and fits one query.
6. **CLI parity (ADR-015):** `clavesa segments query|list|save|delete`
   call the same service methods, with `--json`.

## Consequences

**Positive**

- No request value ever becomes SQL text: the only SQL is the deployed
  dataset. The query path is safer than SQL generation.
- The counts change at once as conditions change, after one load.
- Local workspaces work on the phone, at no Athena cost.

**Negative and costs**

- **Cost per query.** A cloud load is one Athena query at the 10 MB
  minimum: 5.00 USD per TB scanned in eu-north-1 (AWS Price List API,
  usage type `EUN1-DataScannedInTB`, 2026-12-06; the 10 MB minimum is on
  <https://aws.amazon.com/athena/pricing/>), so 10 MB x 5 USD/TB =
  **0.00005 USD per load**. Changes to conditions within 10 minutes cost
  nothing more in Athena. Each warm Lambda instance and each view (a
  viewer and an admin) keeps its own copy, so a load can cost 2 or 3
  queries (0.00015 USD) when several instances are cold. A local workspace costs nothing in Athena. Lambda time per
  evaluation is a few ms.
- Memory sets the scale: 50,000 sessions with 5 pages each is about
  17 MB parsed in the Lambda (measured); expired entries are dropped.
  A site past that needs SQL per segment or a rollup; the page says
  when the cap is hit, and the counts are then of part of the data.
- The sessions dataset is per site and written by hand. A site without
  one has no segments.
- Saved segments on the Mac and on the hosted UI are two stores; they
  are not synced.
- The snapshot of a local workspace now carries session rows (point 4).

## The IAM change, and why

Saved segments on the hosted UI (point 5) need one new permission for
the hosted Lambda. It is the only IAM change of this ADR.

- **Account:** personal, 699166197771 (the hosted UI's account).
- **Role:** `clavesa-ui-api`, the hosted Lambda's role. Its inline
  policy (`aws_iam_role_policy.api` in `hosted/infra/api.tf`) gets one
  new statement, `SavedSegments`: Allow `s3:GetObject` and
  `s3:PutObject` on `arn:aws:s3:::clavesa-ui-data-699166197771/segments/*`.
- **What it is for:** Save on the Segments page keeps the saved list of
  each dashboard as one file, `segments/<workspace>/<dashboard>.json`.
  Get reads the list; Put writes it. A save and a delete both rewrite
  the list, so there is no `s3:DeleteObject`. The writes are
  conditional (`If-Match` on the version read, `If-None-Match` for a new
  list), which needs no other action. `s3:ListBucket` on the bucket is
  already in the policy (statement `ListData`), so a missing list reads
  as "none yet" and not as access denied.
- **Why not narrower:** it is two actions on one new prefix, and the
  feature needs both. An existing permission would technically do: the
  role already has Get and Put on `summaries/*`. But that is the prefix
  the Macs publish their summaries into, through the publisher role;
  saved segments there would mix viewer writes with publisher writes, so
  they get their own prefix.
- **Why the admin role:** the daily key may not change a role policy
  (`iam:PutRolePolicy`, an explicit deny since the rights split of
  2026-12-05) or update the Lambda (`lambda:UpdateFunctionCode`, not
  allowed), so the apply runs as `personal-admin` (MFA, 1 hour).
- **The plan** (`make hosted-plan`, 2026-12-06): 0 to add, 2 to change,
  0 to destroy. The two changes are `aws_lambda_function.api` (the new
  code) and `aws_iam_role_policy.api` (the statement above).

## Update (2026-12-06)

ADR-038 (Proposed) would replace points 1, 2 and 4 of this ADR: a
segment source becomes a mapped table chosen on the page, conditions
cover events and their order, and the server composes SQL from a fixed
grammar. Points 3, 5 and 6 stay. This ADR stays as written until
ADR-038 is accepted.

## Update (2026-12-21)

ADR-046 point 4 supersedes point 3 of this ADR for output tables: the
viewers of a workspace get the first rows (at most 20) of each output
table. Segment session rows and event extracts are still not served.
