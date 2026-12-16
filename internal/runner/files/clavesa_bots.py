"""clavesa_bots: the one bot classifier for web-analytics pipelines.

A site's events transform calls flag_bots() on its CloudFront hits, and
every row gets three columns:

  bot_name       '' for a person, else what the request is: a named
                 crawler ("Googlebot"), "headless browser", "old browser",
                 "no user agent", "HTTP library", "Scanner" or "datacenter"
  is_bot         bot_name != ''
  is_datacenter  the client IP is in a hosting or cloud range

Bots are flagged, never dropped: a human number filters on NOT is_bot, and
the crawler story stays visible.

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

# Chrome older than this has been out of support for years: a person does not
# browse with it, a scraper that copied an old string does.
OLD_CHROME_BELOW = 100
_CHROME_RE = re.compile(r"Chrome/(\d+)")

# Playwright's iPhone descriptors stamp every model with the Safari version of
# the WebKit it bundles (Version/27.2) on the model's own iOS (iPhone 13:
# "iPhone OS 15_0"). A real iPhone never sends that pair: Safari 26 and later
# freeze the OS token at 18_x, and older Safari matches its iOS.
_IOS_RE = re.compile(r"iPhone OS (\d+)_.*Version/(\d+)")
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

# Ranges the generated list misses, each with what it is and where it was seen.
EXTRA_V4 = (
    # CenturyLink block a scanner runs from: old Chrome agents, one page view
    # each, three sessions within two minutes (tennis, 2026-11-16 19:14).
    ("205.169.39.0/24", "Scanner"),
    # Ace Data Centers II: in the same burst (tennis, 2026-11-16 19:15).
    ("142.111.0.0/16", "datacenter"),
)

_v4_starts: list[int] | None = None
_v4_ends: list[int] = []
_v6: list[tuple[int, int]] = []
_extra: list[tuple[int, int, str]] = []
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
    _extra = [(int(n.network_address), int(n.broadcast_address), name)
              for n, name in ((ipaddress.ip_network(c), name) for c, name in EXTRA_V4)]
    _v4_starts = starts


def _ip_kind(ip: str | None) -> str:
    """'' for an IP outside every list, else the bot name its range gives."""
    if not ip or ip == "-":
        return ""
    try:
        addr = ipaddress.ip_address(ip.strip())
    except ValueError:
        return ""
    _load()
    x = int(addr)
    if addr.version == 4:
        for start, end, name in _extra:
            if start <= x <= end:
                return name
        i = bisect.bisect_right(_v4_starts, x) - 1
        if i >= 0 and x <= _v4_ends[i]:
            return "datacenter"
        return ""
    return "datacenter" if any(s <= x <= e for s, e in _v6) else ""


def is_datacenter(ip: str | None) -> bool:
    """The client IP is in a hosting, cloud or known scanner range."""
    return _ip_kind(ip) != ""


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
    m = _IOS_RE.search(ua)
    if m:
        os_major, safari_major = int(m.group(1)), int(m.group(2))
        if safari_major >= 26 and os_major != 18:
            return True
        if safari_major < 26 and os_major != safari_major:
            return True
    return False


def ua_bot_name(ua: str | None, extra_tokens: tuple[str, ...] = ()) -> str:
    """What the user agent says the client is: '' for a browser."""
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
    if m and int(m.group(1)) < OLD_CHROME_BELOW:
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


def bot_name(ua: str | None, ip: str | None = None, extra_tokens: tuple[str, ...] = ()) -> str:
    """'' for a person, else what the request is. The user agent's name wins
    over the IP's, so a crawler in a cloud keeps its own name."""
    return ua_bot_name(ua, extra_tokens) or _ip_kind(ip)


def flag_bots(df, ua: str = "ua", ip: str | None = "c_ip", extra_tokens: tuple[str, ...] = ()):
    """df plus bot_name, is_bot and is_datacenter, from its user-agent and
    client-IP columns. ip=None for a pipeline that has no IP column: the
    user-agent rules still apply. The IP column is the caller's to drop."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import BooleanType, StringType

    tokens = tuple(extra_tokens)
    ip_col = F.col(ip) if ip else F.lit(None).cast("string")
    name_udf = F.udf(lambda u, i: bot_name(u, i, tokens), StringType())
    dc_udf = F.udf(is_datacenter, BooleanType())
    return (
        df.withColumn("bot_name", name_udf(F.col(ua), ip_col))
        .withColumn("is_bot", F.col("bot_name") != "")
        .withColumn("is_datacenter", dc_udf(ip_col))
    )
