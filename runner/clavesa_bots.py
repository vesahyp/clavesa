"""clavesa_bots: the one bot classifier for web-analytics pipelines.

A site's events transform calls flag_bots() on its CloudFront hits, and
every row gets three columns:

  bot_name       '' for a person, else what the request is: a named
                 crawler ("Googlebot"), "headless browser", "old browser",
                 "no user agent", "HTTP library", "Scanner" (a scanner
                 that names itself) or "datacenter"
  is_bot         bot_name != ''
  is_datacenter  the client IP is in a hosting or cloud range

Bots are flagged, never dropped: a human number filters on NOT is_bot, and
the crawler story stays visible.

A datacenter IP is a bot by itself only when the caller gives no session.
Consumer VPNs (Mullvad, Opera VPN, Google One VPN) and corporate proxies
egress from hosting ranges, and the people behind them are real, so a
caller that passes session= and event= gets the second-signal rule: a
datacenter IP is a bot only with

  - an old browser (Chrome below 100) from that IP, or
  - a session that saw at most one page view and sent no interaction
    event (click, scroll, inp, plus the site's own
    interaction_events). That is the scanner shape: tennis' launch-day
    scanners loaded one page each in same-minute bursts and did nothing.
  - with viewport=, a session whose window is a headless driver's default
    (HEADLESS_VIEWPORTS: 800x600, 1280x720), whatever it did.

A user agent that says "Edge/<n>" (EdgeHTML) beside Chrome newer than 70
is forged, a "headless browser" from any IP: EdgeHTML ended at Chrome/70.
So is "Chrome/<n>.<n>" with no third version part.

With webdriver=, a hit whose browser reported navigator.webdriver true
(the tracker's wd=1) is a "headless browser" from any IP: WebDriver,
Playwright and Puppeteer set it, and a person's browser does not. With
session= it spreads to the whole session. Since v2.34.4 the tracker
sends nothing at all for such a browser unless a test opts in
(window.__TRACKER_TEST__), and then wd=1 rides on every beacon; v2.34.3
sent it on session_start only.

With session= and event=, a session that never loaded a page is "no page
load", from any IP: no session_start, no pageview and nothing but what a
page reports by itself as it closes or scrolls past (NO_VISIT_EVENTS:
session_end, lcp, cls, view, displayed). kirja.tienoo.com 2026-12-18: a
Playwright check's lcp and cls escaped its page.route as the context
closed and counted as a visitor. A tab left open overnight and closed
the next day looks the same, and it is no visit on that day either. A
phone app or tab resumed after the 30-minute session ends starts a
session with no session_start or pageview too, but it sends the site's
own events (a tap, a screen), and any event outside NO_VISIT_EVENTS
keeps the session a person.

Without the session columns (raw log lines, or one hit in bot_name()) the
v2.34.0 rule stays: a datacenter IP alone makes a bot, and flag_bots
writes one warning line that names the fix. So no caller loses its
scanner flags when its runner moves to this version.

A hit with no session (session column null or empty: a page request, not a
beacon) has no second signal, so the v2.34.0 rule holds for it: a
datacenter IP alone makes a bot.

An automation user agent (headless, Playwright, a named crawler) is a bot
on its own, from any IP. With session=, automation is a verdict per
session: when one hit of a session is a "headless browser" (an automation
token, a site's extra_tokens, a Playwright iPhone descriptor, no engine),
every hit of that session is a "headless browser". A Playwright run that
emulates an iPhone sends its unload beacons with the real HeadlessChrome
agent, and the session must not count as both a bot and a person. Other
verdicts (no user agent, an old Chrome from a datacenter IP, a named
crawler) stay on their own hit.

The rules come from the sites that learned them:

- user agent (tennis-courts, 2026-11): the named crawlers and scanners,
  automation tokens (headless, Playwright, Puppeteer, Selenium), Chrome
  older than 100, Playwright's iPhone descriptors (a Safari version that
  does not go with the iOS version), and agents that name no browser
  engine. crawlerdetect, when installed, catches the long tail.
- client IP (ecarbrowser, 2026-06): datacenter ranges. Scanners that send
  a normal browser agent from a cloud VM are the most of what a small,
  new site sees: on tennis' launch day (2026-11-16) 18 of the 30 sessions
  that had passed the user-agent rules came from GCP, AWS and hosting
  ranges, one page view each in same-minute bursts.

The IPv4 ranges are runner/clavesa_bots_ranges_v4.txt (`make
datacenter-ranges` refreshes it); the IPv6 hosters and the curated ranges
the list misses are below. An IP that does not parse is not a datacenter:
a visitor we cannot place is never filed as a bot for it.

Site-specific rules stay in the site: a site's own check tool that sends
a tagged user agent passes its token in extra_tokens. A site's own
browser runs that do not test the beacons set window.__PRERENDER__, and
the tracker sends nothing (web-tracker/README.md).

Stdlib only at import time; pyspark is imported inside flag_bots, so the
unit tests run with plain python3.
"""

from __future__ import annotations

import bisect
import ipaddress
import os
import re
import sys
from urllib.parse import unquote

RANGES_V4 = os.path.join(os.path.dirname(os.path.abspath(__file__)), "clavesa_bots_ranges_v4.txt")

# Tokens no real browser sends: automation that does not declare itself.
AUTOMATION_TOKENS = ("headless", "phantomjs", "puppeteer", "playwright", "selenium", "dataprovider")

# Crawlers worth a stable name, matched before crawlerdetect so the name does
# not change with the library version. Then scanners and fetch libraries seen
# in the tennis logs that crawlerdetect does not name (2026-11-26).
NAMED_BOTS = (
    ("googlebot", "Googlebot"),
    ("google-inspectiontool", "Googlebot"),
    ("bingbot", "Bingbot"),
    ("duckduckbot", "DuckDuckBot"),
    ("yandex", "Yandex"),
    ("baiduspider", "Baidu"),
    ("applebot", "Applebot"),
    ("gptbot", "GPTBot"),
    ("oai-searchbot", "GPTBot"),
    ("chatgpt-user", "GPTBot"),
    ("claudebot", "ClaudeBot"),
    ("claude-web", "ClaudeBot"),
    ("anthropic-ai", "ClaudeBot"),
    ("perplexitybot", "PerplexityBot"),
    ("bytespider", "Bytespider"),
    ("ahrefsbot", "Ahrefs"),
    ("semrushbot", "Semrush"),
    ("facebookexternalhit", "Facebook"),
    ("twitterbot", "X"),
    ("linkedinbot", "LinkedIn"),
    ("slackbot", "Slack"),
    ("discordbot", "Discord"),
    ("telegrambot", "Telegram"),
    ("mastodon", "Mastodon"),
    ("l9scan", "Scanner"),
    ("leakix", "Scanner"),
    ("modatscanner", "Scanner"),
    ("censys", "Scanner"),
    ("recordedfuture", "Scanner"),
    ("rust_sniffer", "Scanner"),
    ("databot", "Scanner"),
    ("python-httpx", "HTTP library"),
    ("python-requests", "HTTP library"),
    ("aiohttp", "HTTP library"),
    ("scrapy", "HTTP library"),
    ("go-http-client", "HTTP library"),
    ("curl/", "HTTP library"),
)

# Chrome older than this has been out of support for years. A scraper that
# copied an old string sends it, but so does an old kiosk or a locked-down
# work machine, so it counts only from a datacenter IP.
OLD_CHROME_BELOW = 100
_CHROME_RE = re.compile(r"Chrome/(\d+)")

# Playwright's iPhone descriptors stamp every model with the Safari version of
# the WebKit it bundles (Version/27.2) on the model's own iOS (iPhone 13:
# "iPhone OS 15_0"). A real iPhone never sends that pair: Safari 26 and later
# freeze the OS token at 18_x, and older Safari matches its iOS.
_IOS_RE = re.compile(r"iPhone OS (\d+)_.*Version/(\d+)")
# EdgeHTML, the engine of the old Edge, sent "Edge/<n>" and ended at
# Chrome/70 in its agent; Chromium Edge sends "Edg/". So "Edge/" beside a
# newer Chrome is a forged agent: Puppeteer clicks on clavesa.dev from Google
# Cloud sent Chrome/125 with Edge/12.246 (2026-10 and 11, the same IPs on
# tennis).
_EDGE_RE = re.compile(r"\bEdge/\d")
EDGEHTML_LAST_CHROME = 70
# Chrome writes four version parts (Chrome/131.0.6778.85, or Chrome/131.0.0.0
# since the reduced agent), Chromium browsers too. "Chrome/131.0" with no
# third part is a hand-made agent: Playwright on clavesa.dev from
# 2a10:a5c0:fd:700::/64 (2026-12-12), and page requests with no beacon from
# scanners on all five sites (2026-09 to 12).
_TWO_PART_CHROME_RE = re.compile(r"\bChrome/\d+\.\d+(?![.\d])")
# Every real browser names its engine. "Mozilla/5.0 (iPhone)" with nothing
# after it was a hand-made test agent (tennis, 2026-11-16).
_ENGINES = ("applewebkit", "gecko", "trident", "presto")

# Hosting IPv6 allocations (the v4 list has no v6): ecarbrowser's curated set,
# only unambiguous blocks.
DATACENTER_V6 = (
    "2001:bc8::/32",   # Scaleway / Online.net
    "2001:41d0::/32",  # OVH
    "2a01:4f8::/29",   # Hetzner (2a01:4f8:: to 2a01:4ff::)
    "2604:a880::/32",  # DigitalOcean
    "2a03:b0c0::/32",  # DigitalOcean AMS
    "2600:3c00::/30",  # Linode
    "2600:1f00::/24",  # AWS
    "2600:1900::/28",  # Google Cloud
)

# Ranges the generated list misses, each with where it was seen. Like the
# list, they are evidence that needs a second signal.
EXTRA_V4 = (
    # CenturyLink block a scanner runs from: old Chrome agents, one page view
    # each, three sessions within two minutes (tennis, 2026-11-16 19:14).
    "205.169.39.0/24",
    # Ace Data Centers II: in the same burst (tennis, 2026-11-16 19:15).
    "142.111.0.0/16",
)

# The default window of the two headless drivers: Puppeteer 800x600,
# Playwright 1280x720 (the tracker's vw x vh on session_start). A person
# has that window too, so it is only a second signal for a datacenter IP:
# on clavesa.dev all datacenter sessions that clicked or scrolled with one
# of these sizes were Puppeteer or Playwright (2026-09 to 11).
HEADLESS_VIEWPORTS = ("800x600", "1280x720")

# The tracker's events that only a person causes: a click, a scroll past a
# depth mark after a person's input, an interaction latency (INP is reported
# only after input). Not email_click: the tracker sends it at init when the
# URL has ?em=, with no input, so a scanner that fetches a campaign link sends
# it too. A site adds its own in flag_bots(interaction_events=...).
INTERACTION_EVENTS = ("click", "scroll", "inp")

# The tracker's events that a page sends by itself, with no page load in
# the session and no input: session_end, lcp and cls on pagehide, view and
# displayed when an element is on screen. A session of only these is "no
# page load" (with session= and event=).
NO_VISIT_EVENTS = ("session_end", "lcp", "cls", "view", "displayed")

SESSION_WARNING = (
    "[clavesa] WARNING clavesa_bots: flag_bots ran without session= and event=, so every "
    "hit from a datacenter IP is a bot, VPN and corporate-proxy readers too. Fix: pass "
    "session=<session id column> and event=<event name column> (ADR-043, v2.34.1).")

_v4_starts: list[int] | None = None
_v4_ends: list[int] = []
_v6: list[tuple[int, int]] = []
_extra: list[tuple[int, int]] = []
_crawler = None
_crawler_tried = False


def _load() -> None:
    global _v4_starts, _v4_ends, _v6, _extra
    if _v4_starts is not None:
        return
    starts, ends = [], []
    try:
        with open(RANGES_V4) as f:
            for line in f:
                if not line.strip() or line.startswith("#"):
                    continue
                a, b = line.split()
                starts.append(int(a))
                ends.append(int(b))
    except OSError:
        # The file missing must not empty the table: IP checks find nothing.
        starts, ends = [], []
    _v4_ends = ends
    _v6 = [(int(n.network_address), int(n.broadcast_address))
           for n in (ipaddress.ip_network(c, strict=False) for c in DATACENTER_V6)]
    _extra = [(int(n.network_address), int(n.broadcast_address))
              for n in (ipaddress.ip_network(c) for c in EXTRA_V4)]
    _v4_starts = starts


def is_datacenter(ip: str | None) -> bool:
    """The client IP is in a hosting, cloud or known scanner range."""
    if not ip or ip == "-":
        return False
    try:
        addr = ipaddress.ip_address(ip.strip())
    except ValueError:
        return False
    _load()
    x = int(addr)
    if addr.version == 4:
        if any(s <= x <= e for s, e in _extra):
            return True
        i = bisect.bisect_right(_v4_starts, x) - 1
        return i >= 0 and x <= _v4_ends[i]
    return any(s <= x <= e for s, e in _v6)


def _crawlerdetect():
    global _crawler, _crawler_tried
    if not _crawler_tried:
        _crawler_tried = True
        try:
            from crawlerdetect import CrawlerDetect
            _crawler = CrawlerDetect()
        except Exception:
            _crawler = None
    return _crawler


def _automation_ua(ua: str) -> bool:
    """A user agent no real browser sends: a test tool that forgot its tag."""
    low = ua.lower()
    if low.startswith("mozilla/") and not any(e in low for e in _ENGINES):
        return True
    if _TWO_PART_CHROME_RE.search(ua):
        return True
    if _EDGE_RE.search(ua):
        c = _CHROME_RE.search(ua)
        if c and int(c.group(1)) > EDGEHTML_LAST_CHROME:
            return True
    m = _IOS_RE.search(ua)
    if m:
        os_major, safari_major = int(m.group(1)), int(m.group(2))
        if safari_major >= 26 and os_major != 18:
            return True
        if safari_major < 26 and os_major != safari_major:
            return True
    return False


def ua_bot_name(ua: str | None, extra_tokens: tuple[str, ...] = (), datacenter: bool = False) -> str:
    """What the user agent says the client is: '' for a browser. An old
    Chrome is a bot only when datacenter says the IP is a hosting one."""
    if not ua or ua == "-":
        return "no user agent"
    ua = unquote(ua) if "%" in ua else ua
    # A Python bytes repr (b'Mozilla/5.0 ...') is a script, not a browser.
    if ua[:2] in ("b'", 'b"'):
        return "HTTP library"
    low = ua.lower()
    for token, name in NAMED_BOTS:
        if token in low:
            return name
    if any(t in low for t in AUTOMATION_TOKENS) or any(t.lower() in low for t in extra_tokens if t):
        return "headless browser"
    m = _CHROME_RE.search(ua)
    if m and int(m.group(1)) < OLD_CHROME_BELOW and datacenter:
        return "old browser"
    cd = _crawlerdetect()
    if cd is not None:
        try:
            if cd.isCrawler(ua):
                return str(cd.getMatches() or "other crawler")[:40]
        except Exception:
            pass
    if _automation_ua(ua):
        return "headless browser"
    return ""


def classify(ua: str | None, ip: str | None = None, extra_tokens: tuple[str, ...] = ()) -> tuple[str, bool]:
    """One hit: (the bot_name the user agent gives, with an old Chrome
    counted only from a datacenter IP; is_datacenter). A datacenter IP
    alone gives ''; the caller decides with or without a session."""
    dc = is_datacenter(ip)
    return ua_bot_name(ua, extra_tokens, dc), dc


def bot_name(ua: str | None, ip: str | None = None, extra_tokens: tuple[str, ...] = ()) -> str:
    """'' for a person, else what one hit is. A single hit has no session,
    so a datacenter IP alone makes a bot here (the v2.34.0 rule)."""
    name, dc = classify(ua, ip, extra_tokens)
    return name or ("datacenter" if dc else "")


def session_is_bot(datacenter: bool, pageviews: int, interactions: int) -> bool:
    """The second signal for a datacenter IP: the session saw at most one
    page and did nothing on it."""
    return bool(datacenter) and pageviews <= 1 and interactions == 0


def flag_bots(df, ua: str = "ua", ip: str | None = "c_ip", session: str | None = None,
              event: str | None = None, extra_tokens: tuple[str, ...] = (),
              interaction_events: tuple[str, ...] = (), viewport: str | None = None,
              webdriver: str | None = None):
    """df plus bot_name, is_bot and is_datacenter.

    ua, ip: the user-agent and client-IP columns (ip=None when there is
    none: the user-agent rules still apply). session, event: the session id
    and event name columns, for the second-signal rule of a datacenter IP.
    Both default to None, for a frame of raw log lines that has neither:
    then a datacenter IP alone makes a bot (the v2.34.0 rule) and one
    warning line names the fix. A name given for a column the frame does
    not have is an error, not a silent skip. interaction_events: the site's own events
    that only a person causes, beside INTERACTION_EVENTS: never an event
    that fires on load or on a timer without input, which a scanner sends
    too. With session=, a row whose session is null or empty gets the
    v2.34.0 rule, and one "headless browser" hit makes every hit of its
    session a "headless browser". viewport: optional, with session=, a
    column with the window as "<vw>x<vh>" (the tracker's vw and vh on
    session_start, null on other rows): a datacenter session with a
    HEADLESS_VIEWPORTS size is a bot whatever it did.
    webdriver: optional,
    a column that is 1 or true when the browser reported
    navigator.webdriver (the tracker's wd, on every beacon since
    v2.34.4 and on session_start before): that hit is a "headless
    browser", and with session= its whole session. The IP column is the caller's to drop."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F
    from pyspark.sql.types import BooleanType, StringType, StructField, StructType

    for what, col in (("ua", ua), ("ip", ip), ("session", session), ("event", event), ("viewport", viewport),
                      ("webdriver", webdriver)):
        if col and col not in df.columns:
            raise ValueError(f"flag_bots: {what}={col!r} is not a column of the frame ({', '.join(df.columns)})")
    if bool(session) != bool(event):
        raise ValueError("flag_bots: the session rule needs both session= and event=")
    if viewport and not session:
        raise ValueError("flag_bots: viewport= is a session signal and needs session= and event=")
    if ip and not session:
        # The v2.34.0 rule stays (a datacenter IP alone is a bot), so VPN
        # readers count as bots. Loud, so the site moves to the session rule.
        print(SESSION_WARNING, file=sys.stderr, flush=True)
    tokens = tuple(extra_tokens)
    ip_col = F.col(ip) if ip else F.lit(None).cast("string")
    hit_udf = F.udf(lambda u, i: classify(u, i, tokens), StructType([
        StructField("bot_name", StringType()), StructField("is_datacenter", BooleanType())]))
    tmp = "__clavesa_bots_hit"
    out = df.withColumn(tmp, hit_udf(F.col(ua), ip_col))
    out = out.withColumn("is_datacenter", F.col(tmp + ".is_datacenter"))
    name = F.col(tmp + ".bot_name")
    if webdriver:
        # The browser said it is driven by automation.
        driven = F.lower(F.col(webdriver).cast("string")).isin("1", "true")
        name = F.when(driven, F.lit("headless browser")).otherwise(name)
    if session and event:
        w = Window.partitionBy(F.col(session))
        # An empty session id is no session: it would join every such hit
        # of every day into one session.
        has_sid = F.col(session).isNotNull() & (F.col(session) != "")
        acts = list(INTERACTION_EVENTS) + [e for e in interaction_events if e]
        pageviews = F.sum(F.when(F.col(event) == "pageview", 1).otherwise(0)).over(w)
        interactions = F.sum(F.when(F.col(event).isin(acts), 1).otherwise(0)).over(w)
        dc_session = F.max(F.col("is_datacenter").cast("int")).over(w) == 1
        passive = (pageviews <= 1) & (interactions == 0)
        if viewport:
            # A headless driver's default window: a bot even when it clicks.
            headless_size = F.max(F.col(viewport).isin(list(HEADLESS_VIEWPORTS)).cast("int")).over(w) == 1
            passive = passive | headless_size
        scanner = has_sid & dc_session & passive
        # One verdict per session: when one hit has an automation user agent
        # (a Playwright run's unload beacons carry HeadlessChrome), every hit
        # of the session is a headless browser. Only automation spreads: a
        # missing agent or an IP-dependent old Chrome stays on its own hit.
        automated = F.max((name == "headless browser").cast("int")).over(w) == 1
        # Nothing in the session but what a page sends by itself as it
        # closes or scrolls: no page was loaded in it (module docstring).
        acted = F.max(F.coalesce(
            (~F.col(event).isin(list(NO_VISIT_EVENTS))).cast("int"), F.lit(0))).over(w) == 1
        no_visit = has_sid & ~acted
        name = (F.when(has_sid & automated, F.lit("headless browser"))
                .when(name != "", name)
                .when(scanner, F.lit("datacenter"))
                .when(no_visit, F.lit("no page load"))
                # A hit with no session (a page request, not a beacon) has
                # no second signal: the v2.34.0 rule.
                .when(~has_sid & F.col("is_datacenter"), F.lit("datacenter"))
                .otherwise(F.lit("")))
    else:
        name = F.when(name != "", name).when(F.col("is_datacenter"), F.lit("datacenter")).otherwise(F.lit(""))
    return (
        out.withColumn("bot_name", name)
        .withColumn("is_bot", F.col("bot_name") != "")
        .drop(tmp)
    )
