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
   (`click`, `scroll`, `inp`, plus the site's own events in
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

## Update (2026-12-16, after v2.34.2): only automation spreads, and scroll needs input

The review of v2.34.2 found three more faults.

1. **Every bot user agent spread to the session.** A missing user agent on
   one beacon, or an old Chrome on the one hit that came from a datacenter
   IP, made a person's whole session a bot. Now only a `headless browser`
   hit (an automation token, a site's `extra_tokens`, a Playwright iPhone
   descriptor, no engine) spreads: every hit of that session is a
   `headless browser`, so a session has one `bot_name`. Other verdicts stay
   on their own hit.
2. **An empty session id joined unrelated hits.** A site that parses `sid=`
   with `keep_blank_values` gives `""`. That is no session, as null is, and
   gets the v2.34.0 rule.
3. **`scroll` fired with no person.** The browser scrolls by itself when a
   URL has an anchor (a link to `https://podbay.tienoo.com/#setup`) and when
   it restores a position on Back or reload. A headless datacenter session
   opened on an anchor sent `scroll`, an interaction event, and passed the
   session rule. `tracker.js` now sends `scroll` only after a trusted wheel,
   touch, key or press. `make tracker-scroll-check` drives the cases in
   chromium; on the v2.34.2 tracker the anchor jump, a script scroll and a
   dispatched wheel each send `scroll`.

4. **`email_click` fired with no person.** The tracker sends it at init
   when the URL has `?em=`, so a scanner that fetches a campaign link sends
   it. It is no longer in `INTERACTION_EVENTS` (now `click`, `scroll`,
   `inp`).
5. **A script's click counted.** `tracker.js` now ignores a click event
   that is not trusted, as it does for the inputs that open `scroll`.

Logs collected before a site deploys the new tracker still carry such
`scroll` and `click` events: the tracker fixes apply to new beacons only.

The clavesa.dev site's own pipeline (`site/analytics/clavesa/traffic`) now
passes `session=` and `event=`, so it gets the second-signal rule too.
That made 8 datacenter sessions from 2026-09 to 11 people, and a second
review found all 8 were bots: 4 Puppeteer runs from Google Cloud that
clicked once in an 800x600 window, three with a forged `Chrome/125 ...
Edge/12.246` agent (the same IPs also on tennis), and Playwright runs from
Hetzner and OVH that scrolled in a 1280x720 window. Two more rules:

6. **A forged old Edge is a headless browser, from any IP.** EdgeHTML sent
   `Edge/<n>` and ended at Chrome/70; Chromium Edge sends `Edg/`. So
   `Edge/<n>` beside a Chrome newer than 70 is no real browser.
7. **A headless driver's default window is a second signal.** A new
   optional `flag_bots` column, `viewport=`, carries the window as
   `<vw>x<vh>` from `session_start`. A datacenter session whose window is
   800x600 (Puppeteer) or 1280x720 (Playwright) is a bot, whatever it
   clicked or scrolled. From a home IP the same window is a person: people
   have such windows too, so the size is evidence only beside a datacenter
   IP. A datacenter session with another window and an interaction stays a
   person (6388d382: Opera from an OVH IPv6, 1366x900, one scroll).

A third review found 3 more sessions among the people that looked automated:
45705fc9 and bd8149a8 (2026-12-12, Playwright in a 1280x720 window with
`Chrome/131.0`, from 2a10:a5c0:fd:700::/64, which is in no datacenter
list) and dfcca439 (2026-12-16, an iPhone Safari 18.3 agent in an 800x600
window). Two more rules, each a "headless browser" from any IP:

8. **`navigator.webdriver`.** The tracker sends `wd=1` on
   `session_start` when the browser reports it (WebDriver, Playwright and
   Puppeteer set it; a person's browser does not). A new optional
   `flag_bots` column, `webdriver=`, reads it, and the verdict spreads to
   the session. It catches automation that hides its agent and its IP,
   from the day a site's tracker sends it; the window rules stay for the
   logs collected before.
9. **A two-part Chrome version.** Chrome and every Chromium browser write
   four parts (`Chrome/131.0.0.0`). In the five log caches (2026-09 to
   12) `Chrome/<n>.<n>` came only from the two Playwright sessions above
   and from page requests that sent no beacon.

A third rule, an iPhone agent in a window 0.7 to 1.8 times as wide as it
is high, was dropped in the fourth review: a 16:9 iPhone held sideways
with no browser bars (a home-screen web app, a full-screen in-app view)
measures 667x375 or 736x414, ratio 1.78, and no data showed that every
iPhone on its side is wider than that. So dfcca439 counts as a person
again; `webdriver=` catches automation that copies an iPhone agent from
now on.

The cookbook recipe and clavesa.dev's own pipeline pass `viewport=` and
`webdriver=`.
Counts: [shared-rules.md](../reviews/2026-12-16-bot-classifier/shared-rules.md)
(clavesa.dev 32 to 25 with rules 6 and 7, 25 to 23 with rules 8 and 9; tennis-courts and podbay do not move).
tennis-courts and podbay can pass them once their runner is v2.34.3 or later.
The counts before and after, per pipeline, are in
[docs/reviews/2026-12-16-bot-classifier/after-v2.34.2.md](../reviews/2026-12-16-bot-classifier/after-v2.34.2.md).
