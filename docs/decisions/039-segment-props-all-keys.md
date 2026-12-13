---
adr: 39
title: A segment extract keeps every event property key, with no allowlist and no value redaction
date: 2026-12-13
status: Accepted
deciders: Vesa
---

# 039: A segment extract keeps every event property key

Amends [ADR-038](038-segment-builder-v2.md) on one point: the event
property allowlist (`segments.props_allow` in `clavesa.json`). The rest
of ADR-038 holds.

## Context

ADR-038 kept only the property keys an owner named in
`segments.props_allow`, empty by default, because a value can be
personal data (an email in `em`). In practice the list was always one
key behind. omatienoo-traffic sends a `lang` event with `v=fi` or `v=en`;
`v` was not on its list, so the event reached segments without its
value, and nobody could filter or split by language.

Vesa's rule of 2026-12-13 (jeeves `CLAUDE.md`, "GDPR is not designed
into features"): separate GDPR audits cover the regulation, so a feature
is not limited for "could be personal data" reasons. No allowlists, no
redaction, no consent gates added on our own. Real security still holds.

## Decision

1. Every key of an event's properties reaches the segment extract, for
   every workspace (Ready tables, mapped tables, local and cloud), except
   the six in point 3. There is no allowlist and no value redaction. For
   size, keys and values are cut to `segments.MaxValueLen` and a row keeps
   at most 30 keys, the first in name order: the beacon endpoint is
   public, so the sender chooses what a row carries.
2. `segments.props_allow` is gone from the code. A `clavesa.json` that
   still has it loads, and the key is ignored. `"segments": {}` turns
   segments on, as before.
3. The real-security parts of ADR-038 stay: the visitor and session ids
   are keyed with the per-workspace HMAC secret, which never leaves the
   Mac, and the workspace boundary (ADR-035) holds. To keep the keyed ids
   meaningful, `uid`, `sid` and `aid` are dropped by name (raw ids that
   would sit beside the keyed ones; `aid` is the signed-in user's id that
   the tracker's `setAuthId` adds), and so is any property whose value
   equals the row's own raw visitor or session id. This is about the id
   keying, not about personal data. `t`, `e` and `p` are dropped too: the
   event's own time, and copies of the event and page columns, which made
   up most of the dictionary and led the drill's chips.
4. Page and referrer keep their ADR-038 rules (path only, host only):
   those are what the filters and the breakdown are built on. A property
   named `ref` is cut to its host the same way.

## Consequences

- Any property a tracker sends can be filtered and split on with no
  config change: `lang` where `v` is `fi`, split by `v`.
- The snapshot and the hosted extract are larger: the keys of every
  event travel. A published summary is capped at 2 MB
  (`PublishMaxBytes`), and with `t`, `e` and `p` the omatienoo-traffic
  summary was 1.76 MB of it.
- A property that holds an email or another personal value now reaches
  the hosted UI, to the viewers of that workspace only. Whether that is
  acceptable is the GDPR audit's question, not this feature's.
- An id that a tracker sends under a property name but with a different
  value from the mapped id column (another user's id, a hashed id) is
  not dropped, unless the name is `uid`, `sid` or `aid`.
