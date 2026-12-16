---
adr: 43
title: One bot classifier in the runner image flags crawlers, test runs and datacenter scanners for every site
date: 2026-12-16
status: Accepted
deciders: Vesa
---

# 043: One bot classifier for every site

Adds to the [cloudfront-web-analytics recipe](../cookbook/cloudfront-web-analytics.md)
and the [web tracker](../../web-tracker/README.md). Changes the runner image
(one module, one data file, one package) and the tracker (one line).

## Context

tennis-courts' launch day (2026-11-16) showed 34 sessions. About 24 were
scanners on cloud VMs (GCP, AWS, hosting ranges and 205.169.39.x) with an
ordinary browser agent, one page view each in same-minute bursts, and most
of the rest were the site's own Playwright runs. No user-agent rule sees
the scanners; their IP does.

Each site had its own answer. tennis-courts and podbay keep a copy of an
`events.py` with the best user-agent rules (Playwright's iPhone
descriptors, agents with no browser engine, old Chrome). ecarbrowser has
the datacenter IP ranges and switches its tracker off for its own
prerender with `window.__PRERENDER__`. clavesa.dev reads another range
list from S3. A site that starts tomorrow copies one of them, and every
fix lands in one site only. Vesa (2026-12-13): a feature that other sites
want goes into the shared tracker and pipeline.

## Decision

1. **The classifier ships in the runner image.** `clavesa_bots` (one
   module in site-packages, so the Python workers that run its UDFs import
   it too) with `flag_bots(df, ua=, ip=, extra_tokens=)`. A site's
   transform calls it; nothing is configured per workspace.
2. **Flag, do not delete.** It adds `bot_name` ('' for a person),
   `is_bot` and `is_datacenter`. Human numbers filter on `is_bot`; the
   bot rows stay, so the crawler story is visible and a wrong flag can be
   seen and fixed.
3. **The rules.** The user-agent rules from tennis-courts' `events.py`
   (named crawlers and scanners, automation tokens, Chrome older than 100,
   Safari and iOS versions that no real iPhone sends together, no browser
   engine), crawlerdetect for the long tail, then the client IP:
   ecarbrowser's datacenter list (X4BNet, IPv4) as a file in the image,
   its curated IPv6 hosters, and curated ranges the list misses, each
   with where it was seen. The user agent's name wins over the IP's.
4. **The data is in the release.** `make datacenter-ranges` refreshes the
   range file and the next release ships it. No S3 object to set up, no
   download per run, the same answer locally and in the cloud.
5. **An unknown IP is a person.** An IP that does not parse, or a
   pipeline with no IP column, gets only the user-agent rules. There is no
   allowlist or blocklist for a home network: a real phone uses it.
6. **Own test runs.** The tracker turns itself off when
   `window.__PRERENDER__` is set, whatever the site's config says. A run
   that tests the beacons tags its agent and the site passes the token in
   `extra_tokens`: the one site-specific rule, and it stays in the site.

## Consequences

- tennis-courts' history: 107 human sessions become 80; 16.11 goes from
  30 to 8 (the 30 already excludes the four test sessions its own
  2026-12-16 fix caught). Every newly flagged session came from a cloud or
  hosting range, and no session the old rules called a bot became a
  person.
- tennis-courts, podbay and clavesa.dev move to `flag_bots` and delete
  their copies once their workspaces build on this release.
- The image gains about 1 MB (the range file and crawlerdetect). The
  bisect is per row, in a UDF; at a site's volume that is noise.
- A scanner on a residential proxy still passes. That needs behaviour
  (one page view, same-minute bursts), which is a later step on the same
  columns.
