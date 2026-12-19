---
adr: 42
title: A people segment lists its members, with the user store's columns
date: 2026-12-16
status: Accepted
deciders: Vesa
---

# 042: Segment members

Adds to [ADR-041](041-known-users.md) (known users) and
[ADR-038](038-segment-builder-v2.md) (the segment builder).

## Context

A people segment gives a size and a trend: "Plan is paid: 1 person, and
75 matching accounts with no visit in this range". To act on it (write
to the paying customers who did not come back), Vesa needs the accounts
themselves: who they are, when each one last came, and how often.

## Decision

1. **A request can ask for the members.** `members: true` on a v2 query
   in scope people answers with `members` on the first segment: the
   known users who match it. In another scope it is an error. The
   answer holds at most 5,000 members and at most 2.5 MB of them
   (since 2026-12-18 one page of them, point 2),
   measured as the hosted Lambda sends them (its response limit is
   6 MB); a cut list says so, with the counts of the whole list, and the
   CLI lists every member. *Amended 2026-12-16 (v2.33.1).* It is the
   same query (POST /segments/query, allowed in read-only mode), so the
   member list has the workspace boundary of every segment answer: one
   workspace's data, for the viewers of that workspace only.
2. **A member is a known user.** One row per person of ADR-041 (a user
   id on the events, or a user of the store): the user store's columns,
   the last visit (the newest event up to the range's end, in the
   workspace's zone, also from before the range), and the visits (the
   person's sessions in the range). The accounts with no visit in the
   range match too and come last, marked `no_visit`; they stay out of
   the size, as in ADR-041. *Amended 2026-12-18.* The page folds them
   under one line that says what "no visit" means, and a tap opens
   them. The answer in scope people carries `sign_in_start`, the day of
   the first sign-in (an `auth` event of a person) in the data. When
   that day is after the range's start, the line says "N accounts not
   seen signed in since <day>, when sign-in tracking began", since such
   an account may have come before it, anonymously; with no sign-in in
   the data it says so. The size's "Not counted" line and the CLI use
   the same words. Reason: on
   omatienoo, five days after sign-in tracking began, "Plan is paid"
   listed 75 accounts under "No visit in this range" below 1 with a
   visit, and read as a list of every account.
   *Amended again 2026-12-18.* The no-visit accounts are a count only:
   "75 more match but have not signed in since 2026-12-13, when sign-in
   tracking began". The page has no rows and nothing to open for them,
   and the API sends none of them (the CLI still lists them). The list
   of the members with a visit is sorted and paged on the server:
   `members_sort` ("visits", "last_visit" or a store column, "-" in
   front for largest first), `members_page` from 0, and `members_limit`
   (default 50, at most 5,000; more is a 400). The answer gives
   `offset` and `sort` beside the counts. Only the page's rows are
   built, so a segment of millions sends 50 rows. Download CSV asks for
   up to 5,000 members with a visit in the order on screen and names
   the CLI command when there are more. Reason: Vesa, the same day:
   a list of every account not seen could be millions of rows, and
   nobody reads it.
3. **The fields are the user store's columns.** Every column of the
   mapped users table except the user id, in the table's order, at most
   20, each value cut to 200 characters. The site decides what a member
   shows through what its export writes (email, plan, name, ...); there
   is no extra mapping step. The raw user id stays on the Mac: a member
   is known by its keyed id (ADR-041 point 5), which is the last column
   of the CSV.
4. **The published summary carries the fields.** The extract adds
   `user_cols` and `user_fields` (Dict indexes, one row per user in the
   order of `users`), so the hosted UI lists the same members. A reader
   from before this ADR drops both. No privacy limit is added beyond
   the workspace boundary: the house rule is that GDPR is covered by its
   own audits, not designed into features.
5. **Page and CLI.** On the Segments page, in scope People, a table
   under the breakdown: sort by any column, Download CSV. On the CLI,
   `clavesa segments members` with `--csv` and `--json` (ADR-015). Both
   write the same CSV columns: the store's columns, then `last_visit`,
   `visits`, `no_visit`, `id`. A cell that starts with `=`, `+`, `-` or
   `@` gets a `'` in front, so a spreadsheet never runs it as a formula
   (v2.33.1).

## Consequences

- "Plan is paid, not signed in for 30 days" becomes a list of accounts
  to write to, when the site's user export has an email column.
  omatienoo's export has one since 2026-12-16.
- A deploy of the hosted UI must put the Lambda before the SPA: a
  Lambda from before this ADR answers 400 to `members`.
- The members query runs the segment again with the list; the page asks
  for it apart, so the size and the chart do not wait for it.
