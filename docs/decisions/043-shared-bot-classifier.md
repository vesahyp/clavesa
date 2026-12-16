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
- A scanner on a residential proxy still passes: its IP gives no first
  signal. The session-shape rule of the update below could be widened to
  it, at the cost of flagging real one-page readers.

## Update (2026-12-16, v2.34.1): a datacenter IP alone is not a bot

The review of v2.34.0 found that point 3 flagged real people:

- **iCloud Private Relay.** Relay egresses through Akamai, Cloudflare and
  Fastly, and 22011 of Apple's 41855 IPv4 egress prefixes were in the
  X4BNet list, so a Safari user with Private Relay on was a datacenter
  visitor (172.225.10.1, for example). `make datacenter-ranges` now cuts
  Apple's list (https://mask-api.icloud.com/egress-ip-ranges.csv) out of
  the ranges; none of the prefixes is left. The script also refuses a list
  that covers more than 15% of IPv4 (9.5% today).
- **Consumer VPNs and corporate proxies** (Mullvad, Opera VPN, Google One
  VPN) exit from hosting ranges too.

So point 3 changes for a caller that gives the session. A datacenter IP
is evidence, and it marks a bot only with a second signal:

1. Chrome older than 100 on the hit. An old Chrome alone is also no longer
   a bot (an old kiosk or a locked-down work machine).
2. The session saw at most one page view and sent no interaction event
   (`click`, `scroll`, `inp`, `email_click`, plus the site's own events in
   `interaction_events`). That is the shape of every datacenter session in
   tennis-courts' history: one page each, nothing done on it.

`flag_bots` therefore takes the session and event columns (`session=`,
`event=`). They default to None, because a site that classifies raw log
lines has neither until it parses the beacon. Without them the v2.34.0
rule stays: a datacenter IP alone is a bot, so no caller loses its
scanner flags when its runner moves to this version, and the release
does not wait for the callers. Such a run writes one warning line that
names the fix, in the run log and once more in the CLI output above the
run summary, so it reaches the nightly log tails. A site adopts the
second-signal rule by naming the two columns, in its own time.
`bot_name(ua, ip)`, which classifies one hit with no session, keeps the
v2.34.0 rule too. The rule works per session, so every row of a scanner
session is flagged. The curated ranges lose their `Scanner` name and are plain
datacenter evidence. User-agent rules (automation, named crawlers, the
iPhone descriptors, no engine) stay bots from any IP. One UDF returns a
struct of the hit's `bot_name` and `is_datacenter`. The tracker's check is
`window.__PRERENDER__ === true`, so a page with an element
`id="__PRERENDER__"` does not switch its own tracking off.

On tennis-courts' full history (the same 31 days, re-run on a copy):
with the session columns, every launch-day scanner stays a bot (each saw
one page and did nothing; the rule needs no burst), and 16.11 has 8 human
sessions and all 31 days 80, as with v2.34.0. With tennis' own `back`,
`book`, `day`, `filter`, `link` and `share` as `interaction_events`, one
more person comes back on 16.11 (9; 81 in all): an iPhone in an app's
browser behind a hosting-range proxy that used the day picker and the
filter. Its `look` fires on render and does not count. With tennis'
committed call (no session columns) the numbers are those of v2.34.0 on
every day (8; 80), with the warning. The 34 at launch counted before any
fix.

## Update (2026-12-16, v2.34.2): one verdict per session, and rows with no session

A review of tennis-courts on v2.34.1 found two faults in the session rule.

1. **A session was both a bot and a person.** The user-agent verdict was
   per hit, but the datacenter rule per session. A Playwright run that
   emulates an iPhone sends most beacons with the iPhone agent and its
   unload beacons with the real `HeadlessChrome` agent, so those hits were
   bot rows and the rest human rows. Now, with `session=`, when one hit of
   a session has a bot user agent, every hit of the session is that bot.
2. **A page request with no session was never a datacenter bot.** The
   session rule needs a session id, and a site that classifies its page
   requests with its beacons gives them a null session. A datacenter page
   fetch with a browser agent then had no rule. A row with a null session
   has no second signal, so it gets the v2.34.0 rule: a datacenter IP
   alone makes a bot.

`interaction_events` must name only events that need a person's input.
An event that fires on load or on a timer without input is sent by a
scanner too (tennis' `look` and `link` let scanners through).

On tennis-courts' logs (2026-11-16 to 2026-12-16, tennis' committed
`events.py` at 036b5f8): one session with bot and human rows on v2.34.1
(2026-12-16, the Playwright shape above) and none on v2.34.2; 325
datacenter page fetches are bots again; human sessions 82 on v2.34.1 and
81 on v2.34.2 (the split session).
