---
adr: 40
title: The tracker sends the browser language, and segments read it as a built-in visitor property
date: 2026-12-13
status: Accepted
deciders: Vesa
---

# 040: The browser language is a built-in visitor property

Adds to [ADR-038](038-segment-builder-v2.md) and
[ADR-039](039-segment-props-all-keys.md). Changes the beacon (two new
fields) and the segment extract (one new column).

## Context

omatienoo wanted to know which language its visitors' browsers ask for,
and built it into its own `lang` event. That helps no other site:
ecarbrowser, heineli, clavesa.dev and the rest would each have to build
it again. Vesa (2026-12-13): a field that every site would use goes into
the shared tracker and pipeline, not into one site.

Device and country are already built-in visitor properties of every
segment source: the pipeline gives them, the site writes no code. The
browser language belongs beside them.

## Decision

1. **Beacon.** `tracker.js` puts `bl` on every beacon: `navigator.language`,
   cut to 35 characters (`fi-FI`, `en-US`). It skips `sanitize`, like the
   ids: the tracker makes it, not the site. A site field named `bl` still
   wins, as any site field does.
2. **Where the pipeline finds it.** The segment extract takes the
   language from, in this order: a `bl` column of the table (the
   clavesa.dev `events_typed`), else the `bl` key of the event's
   properties (`props` of `fact_events`, the properties column of a mapped
   table). Every site pipeline that keeps the beacon's query map as
   properties (all the omatienoo-shaped `events` tables, ecarbrowser's
   `fact_events`) gets it with no change. A table with neither has no
   language, as a table without a country column has no country.
3. **Kept only as a language tag.** The beacon endpoint is public, so a
   value is kept only when it is a BCP 47 tag of the shape browsers send
   (`^[A-Za-z]{2,3}(-[A-Za-z0-9]{1,8}){0,3}$`), written in its usual case
   (`fi-FI`, `zh-Hant-TW`, `en`). Anything else is no language. The value
   is the tag as sent: `fi` and `fi-FI` are two values, because they are
   two different browser settings.
4. **Extract column.** `segments.EventColumns` gains `l` as its eleventh
   column. `bl` leaves the properties (it has its column).
5. **Packed once per visitor.** In the published summary the language is
   not a column of every row: `langs` holds pairs of dictionary indexes,
   one pair per visitor, the visitor's newest language. The largest
   summary, ecarbrowser-traffic, is 1.24 MB of the 2 MB `PublishMaxBytes`,
   with 23,442 rows from 1,046 visitors (2026-12-13): a tenth index on
   every row would add about 70 KB, a pair per visitor about 10 KB, and
   the gap grows with the rows a visitor makes. A reader from before this ADR ignores
   `langs`, and a summary from before it reads with no language.
6. **Built-in property.** `attr` conditions take `field: "language"`
   beside `device` and `country`. The answer of a query has the range's
   languages (`choices.languages`), the next conditions include each
   language, and a segment's breakdown has visitors per browser language
   (`top.languages`), which is the split by language on the Segments page.

## Consequences

- Every site that copies the current `tracker.js` and keeps the query map
  in its pipeline can filter and split its segments by browser language,
  with no code of its own. omatienoo's own `lang` event can go.
- A site with an older vendored `tracker.js` sends no `bl` until it
  copies the new file.
- A visitor whose browser language changed in the range counts under its
  newest language only, once published (point 5). On the Mac, before
  publishing, each event keeps its own value.
- The monorepo web-traffic `fact_events` has no `props` column, so heineli
  and webbaa get no language until that pipeline keeps `bl` (as `props`
  or as a column the extract can read). That is a change in the monorepo,
  not here.
- The per-site stats boards (each site's own `analytics.json` board) are
  site code and do not change; they can read `bl` from their own tables
  when a site wants it on its board.

## Update (2026-12-13): no `bls`

A review of v2.31.0 found that `bls` (`navigator.languages` on
`session_start`) went through the site's sanitizer and that nothing in
the pipeline or the UI read it. It is removed from the tracker; point 1
and point 4 above say so. Logs from before the change can still hold a
`bls` key, which stays an ordinary property.
