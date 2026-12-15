---
adr: 41
title: Signed-in users are linked to their browsers, and segments count people with the app's own plan
date: 2026-12-13
status: Accepted
deciders: Vesa
---

# 041: Known users

Adds to [ADR-038](038-segment-builder-v2.md), [ADR-039](039-segment-props-all-keys.md)
and [ADR-040](040-browser-language.md). Part 1 of the known-users plan
(`docs/ideas/lifecycle-messaging.md`), approved by Vesa on 2026-12-13
("Yes, tienoo first"). Part 2 (email to a segment) is not part of this.

## Context

Vesa: "We should have a login-to-userid mapping for each authed app
use/login. Thus we can stitch together browsers/sessions that are paying
customers."

The tracker already has `__clvtracker.setAuthId(id)`: every beacon after
it carries `aid`, and each call with an id sends one `auth` event. No
pipeline kept `aid`, and the segment extract dropped it (ADR-039). So a
paying customer on a phone and a laptop was two visitors, and a segment
could not find a user who did not visit in the range at all.

## Decision

1. **The site passes its own user id.** The app's random user id (the
   Cognito `sub`), never an email address or a name, on each authed app
   load and at sign-in; `setAuthId(null)` at sign-out, before the session
   is removed. The tracker does not change.
2. **The pipeline keeps it.** The beacon's `aid` becomes `user_id` on
   the events table, and every event gets a `person_id`: its `user_id`;
   else the user of its session when the session has exactly one; else
   the user of its browser when the browser has exactly one, in the past
   or the future; else the browser id. A shared browser (two or more
   users) keeps its anonymous events apart. `dim_identity` holds each
   browser seen with a user (`uid`, `user_id`, first and last time). The
   cookbook recipe `cloudfront-web-analytics` is the reference; each site
   copies it.
3. **The app's users are a source.** `dim_user` (user id, plan, the date
   the plan started) comes from the app's own user store, exported to a
   JSON-lines file that the workspace reads as an ordinary source.
4. **The mapping names both.** A segment mapping gets a seventh role,
   **Person** (the `person_id` column), and a **users** block: the user
   store's table, its user id column and its plan column. Both are
   checked against the catalog at save and at every build, as the other
   roles are. `clavesa segments map --person --users-table --users-user
   --users-plan` and Choose a table on the page set them (ADR-015).
5. **The extract keys people like visitors.** The person and the user
   store's ids are HMAC-keyed with the visitor's key (ADR-038 point 4),
   so one user has one keyed id on every browser and in the store, and
   the hosted side never sees a raw user id. `pn` is the twelfth extract
   column, written only on rows whose person is not their browser. In
   the published summary the person is a tenth index on a row that has
   one, and the users are pairs of dictionary indexes (`users`): a
   reader from before this ADR drops both.
6. **The people scope.** A request takes `scope: "people"`. A unit is a
   person, and every user of the store is a person, also one with no
   events in the range: without that, a user who did not sign in for 30
   days has no events in the range and no segment can find them. The
   size counts people; the daily trend counts the people active on a
   day. *Amended 2026-12-14:* the size counts only the people with an
   event in the range, as visitors are counted. People are then more
   than visitors only by the browsers shared by two or more users (each
   user, and the anonymous hits, is one person). A user with no event in
   the range still matches a segment, but is counted apart, as
   `no_visit` ("Not counted: N accounts with no visit in this range" on
   the page, "N matching accounts" under a segment with conditions).
   Counting them as people showed omatienoo 290 people for 207 visitors.
   *Amended 2026-12-15:* a person is a known user only: a user id on the
   events, or a user of the store. A browser that never signed in is a
   visitor and never a person, although point 2 gives its rows the
   browser id as `person_id` (those rows carry no `pn`, point 5). People
   in a range are the known users with an event in it. Before this,
   omatienoo showed 206 people with 1 linked account: 205 of them were
   anonymous browsers. Vesa: "If people dont mean logged in users ... wtf
   does people even mean here". People counts the signed-in users on all
   their browsers and finds the users of the store who did not visit;
   everyone else is under Visitors.
7. **Two conditions.** `{"kind": "signed_in", "n": 1}`: at least n `auth`
   events in the range (and in the segment's When scope), with `not` for
   "not signed in". `attr` takes `field: "plan"`, the person's plan from
   the store (in the visitors scope, the plan of the browser's user).
   The answer has `choices.plans`, the next steps offer each plan and
   Signed in, and `auth` is no longer offered as a plain event. "Plan is
   paid, and not signed in during the last 30 days" is a people segment
   with the range set to 30 days.

## Consequences

- A paying customer is one person on all devices, and "paid but not
  signed in for 30 days" is a segment with its size and trend, on the Mac
  and on the hosted UI.
- Each site adds two lines (`setAuthId`), its pipeline copy and the
  export of its users. Anonymous visitors who never sign in stay browser
  ids.
- A logout clears the id, so the visits after it are not linked; the
  sessions before it stay linked.
- Mapped tables only. The Ready tables (`fact_events`, `events_typed`)
  and the cloud workspace path (one fixed Athena query) get no person
  column yet; a site that wants people maps its events table.
- The user store is read whole at each build, at most
  `EventExtractRows` (200,000) users.
