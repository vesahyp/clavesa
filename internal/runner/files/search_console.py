"""Google Search Console source (the `search_console` input kind).

Pure Python, stdlib only (urllib + json): no Spark, no Google library, so it
is unit-testable against a fake Google (CLAVESA_GOOGLE_ENDPOINT). The runner
turns the rows into a DataFrame and keeps the returned cursor as the input's
watermark.

Descriptor (resolved by Go):
  {"kind": "search_console", "site_url": "sc-domain:example.com",
   "search_type": "web", "start_from": "all" | "YYYY-MM-DD",
   "credentials": {"kind": "google-oauth", "secret": "file:... | env:VAR | arn:..."}}
The secret value is JSON {"client_id", "client_secret", "refresh_token"}.

Rows: date (YYYY-MM-DD), grain, query, page, country, device (None when
not a dimension of the grain), clicks, impressions (int), ctr, position
(float), search_type. The grains (see GRAINS and QUERY_DIMS):
  site     date                                byProperty  complete
  page     date, page                          byPage      complete
  country  date, country                       byProperty  complete
  device   date, device                        byProperty  complete
  query    date, query, page, country, device  byPage      anonymized queries missing
Google leaves out the anonymized queries from every request with query,
and from a byPage request with page plus country or device. So the hidden
share of a day is 1 - clicks(query) / clicks(site). Rows of different
grains must never be added together.

The watermark is the latest date with site rows.

Google's load quota: when a query request still gets HTTP 429 after the
retries, the run keeps the days before the one that failed (every grain of
those days is complete) and moves the watermark to the last of them, so the
next run continues from there. Google asks to wait 15 minutes after a
short-term quota error; the next nightly run is far later than that. A 429
before any day is complete fails the run.

Secrets, refresh tokens and access tokens are never put in a message.
"""

from __future__ import annotations

import datetime as _dt
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable

TOKEN_URL = "https://oauth2.googleapis.com/token"
API_BASE = "https://www.googleapis.com"
ROW_LIMIT = 25000
FIRST_RUN_DAYS = 486  # 16 months, what the API keeps
STALE_DAYS = 7  # a window ending before today-7 with no site rows is empty for good
PREVIEW_DAYS = 7

COLUMNS = ["date", "grain", "query", "page", "country", "device",
           "clicks", "impressions", "ctr", "position", "search_type"]

# The complete grains: (grain, dimensions, aggregationType), one request
# series each over the whole window. Google drops the anonymized queries
# from any request that has query, and also from a byPage request that
# combines page with country or device, so page, country and device are
# separate grains. Measured on sc-domain:tienoo.com, 2026-11-01..2026-12-17:
# date / date,page / date,country / date,device gave 132 clicks,
# date,page,country,device gave 41, the same as date,query.
GRAINS = [
    ("site", ["date"], "byProperty"),
    ("page", ["date", "page"], "byPage"),
    ("country", ["date", "country"], "byProperty"),
    ("device", ["date", "device"], "byProperty"),
]
# The query grain: one request per day (a day of a busy site can pass
# the row limit), byPage. Incomplete: the anonymized queries are missing.
QUERY_DIMS = ["date", "query", "page", "country", "device"]


def _endpoints() -> tuple[str, str]:
    base = os.environ.get("CLAVESA_GOOGLE_ENDPOINT", "").rstrip("/")
    if base:
        return base + "/token", base
    return TOKEN_URL, API_BASE


def _default_resolver(ref: str) -> str:
    if ref.startswith("env:"):
        var = ref[len("env:"):]
        if var not in os.environ:
            raise RuntimeError(f"credential env var {var!r} is not set")
        return os.environ[var]
    if ref.startswith("file:"):
        with open(ref[len("file:"):], "r", encoding="utf-8") as f:
            return f.read().rstrip("\n\r")
    raise RuntimeError("search_console: pass the runner's secret resolver for this secret backend")


def _http(req: urllib.request.Request, attempts: int = 3) -> tuple[int, bytes]:
    """Returns (status, body). Retries 429 and 5xx. Never raises on HTTP status."""
    last: tuple[int, bytes] = (0, b"")
    for i in range(attempts):
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                return resp.status, resp.read()
        except urllib.error.HTTPError as e:
            last = (e.code, e.read() or b"")
            if e.code != 429 and e.code < 500:
                return last
        except urllib.error.URLError as e:
            raise RuntimeError(f"search_console: cannot reach Google: {e.reason}") from None
        if i < attempts - 1:
            time.sleep(1 + i)
    return last


def _json(body: bytes) -> dict[str, Any]:
    try:
        out = json.loads(body.decode("utf-8") or "{}")
    except ValueError:
        return {}
    return out if isinstance(out, dict) else {}


def _access_token(secret_json: str) -> str:
    try:
        sec = json.loads(secret_json)
        cid, csec, rtok = sec["client_id"], sec["client_secret"], sec["refresh_token"]
    except (ValueError, KeyError, TypeError):
        raise RuntimeError(
            "search_console: the credential secret must be JSON with client_id, client_secret and refresh_token; "
            "run `clavesa credential connect-google <name>` to create it"
        ) from None
    token_url, _ = _endpoints()
    data = urllib.parse.urlencode({
        "grant_type": "refresh_token",
        "client_id": cid,
        "client_secret": csec,
        "refresh_token": rtok,
    }).encode("utf-8")
    req = urllib.request.Request(token_url, data=data, method="POST",
                                 headers={"Content-Type": "application/x-www-form-urlencoded"})
    status, body = _http(req)
    payload = _json(body)
    if status != 200 or "access_token" not in payload:
        err = str(payload.get("error", ""))
        if err == "invalid_grant":
            raise RuntimeError(
                "search_console: Google refused the refresh token (invalid_grant). The Google consent expired or was "
                "revoked. Run `clavesa credential connect-google <name>` again. If the OAuth consent screen is in "
                "\"Testing\" status, Google expires its tokens after 7 days: set it to \"In production\"."
            )
        raise RuntimeError(f"search_console: token request failed (HTTP {status}, error {err or 'unknown'})")
    return str(payload["access_token"])


_ACTIVATION_RE = re.compile(r"https://console\.(?:developers|cloud)\.google\.com/[^\s\"'\\]+")


def _api_error(status: int, body: bytes) -> RuntimeError:
    text = body.decode("utf-8", "replace")
    if status == 403 and ("SERVICE_DISABLED" in text or "accessNotConfigured" in text):
        m = _ACTIVATION_RE.search(text)
        url = f" Enable it here: {m.group(0)}" if m else ""
        return RuntimeError(f"search_console: the Search Console API is not enabled in the Google Cloud project of the OAuth client.{url}")
    msg = str(_json(body).get("error", {}).get("message", "")) if isinstance(_json(body).get("error"), dict) else ""
    return RuntimeError(f"search_console: Search Console API returned HTTP {status}" + (f": {msg[:300]}" if msg else ""))


class QuotaError(RuntimeError):
    """HTTP 429 from the Search Analytics API after the retries."""


def _query(token: str, site_url: str, body: dict[str, Any]) -> list[dict[str, Any]]:
    """All rows of one query body, paged with startRow until a short page."""
    _, base = _endpoints()
    url = f"{base}/webmasters/v3/sites/{urllib.parse.quote(site_url, safe='')}/searchAnalytics/query"
    out: list[dict[str, Any]] = []
    start = 0
    while True:
        payload = dict(body, rowLimit=ROW_LIMIT, startRow=start)
        req = urllib.request.Request(
            url, data=json.dumps(payload).encode("utf-8"), method="POST",
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"})
        status, resp = _http(req)
        if status == 429:
            raise QuotaError(
                f"search_console: Google's Search Analytics load quota is used up (HTTP 429, "
                f"{body.get('startDate')}..{body.get('endDate')}). Google asks to wait 15 minutes; "
                "the next run continues from the last complete day.")
        if status != 200:
            raise _api_error(status, resp)
        rows = _json(resp).get("rows") or []
        out.extend(rows)
        if len(rows) < ROW_LIMIT:
            return out
        start += len(rows)


def _row(keys: list[str], dims: list[str], r: dict[str, Any], grain: str, search_type: str) -> dict[str, Any]:
    d = dict(zip(dims, keys))
    return {
        "date": d["date"], "grain": grain,
        "query": d.get("query"), "page": d.get("page"),
        "country": d.get("country"), "device": d.get("device"),
        "clicks": int(round(r.get("clicks", 0))), "impressions": int(round(r.get("impressions", 0))),
        "ctr": float(r.get("ctr", 0.0)), "position": float(r.get("position", 0.0)),
        "search_type": search_type,
    }


def _as_date(v: Any) -> _dt.date:
    if isinstance(v, _dt.datetime):
        return v.date()
    if isinstance(v, _dt.date):
        return v
    return _dt.date.fromisoformat(str(v))


def window(descriptor: dict[str, Any], cursor: str | None, today: _dt.date, preview: bool = False) -> tuple[_dt.date, _dt.date]:
    end = today - _dt.timedelta(days=1)
    if cursor:
        start = _dt.date.fromisoformat(cursor) + _dt.timedelta(days=1)
    else:
        sf = str(descriptor.get("start_from") or "all")
        start = today - _dt.timedelta(days=FIRST_RUN_DAYS) if sf == "all" else _dt.date.fromisoformat(sf)
    if preview:
        start = max(start, today - _dt.timedelta(days=PREVIEW_DAYS))
    return start, end


def fetch(descriptor: dict[str, Any], watermark_cursor: str | None, today: Any,
          resolve_secret: Callable[[str], str] | None = None,
          preview: bool = False) -> tuple[list[dict[str, Any]], str | None]:
    """Returns (rows, new_cursor). new_cursor is the latest imported day, or
    the old cursor when there is nothing to import."""
    today_d = _as_date(today)
    start, end = window(descriptor, watermark_cursor, today_d, preview)
    if start > end:
        return [], watermark_cursor

    creds = descriptor.get("credentials") or {}
    ref = creds.get("secret", "")
    secret = (resolve_secret or _default_resolver)(ref)
    token = _access_token(secret)

    site_url = descriptor["site_url"]
    st = str(descriptor.get("search_type") or "web")

    def body(dims: list[str], s: _dt.date, e: _dt.date, agg: str) -> dict[str, Any]:
        return {"startDate": s.isoformat(), "endDate": e.isoformat(), "dimensions": dims,
                "type": st, "aggregationType": agg, "dataState": "final"}

    rows: list[dict[str, Any]] = []
    site_rows: list[dict[str, Any]] = []
    for grain, dims, agg in GRAINS:
        got = [_row(r["keys"], dims, r, grain, st) for r in _query(token, site_url, body(dims, start, end, agg))]
        if grain == "site":
            site_rows = got
        rows.extend(got)
    dims = QUERY_DIMS
    day = start
    cut: _dt.date | None = None  # last complete day when the quota ran out
    while day <= end:
        try:
            got_q = _query(token, site_url, body(dims, day, day, "byPage"))
        except QuotaError as e:
            if day == start:
                raise
            cut = day - _dt.timedelta(days=1)
            print(f"{e} Kept {start.isoformat()}..{cut.isoformat()}.", file=sys.stderr, flush=True)
            break
        rows.extend(_row(r["keys"], dims, r, "query", st) for r in got_q)
        day += _dt.timedelta(days=1)

    if site_rows:
        new_cursor = max(r["date"] for r in site_rows)
    else:
        # No site rows. Days older than STALE_DAYS are final for good, so a
        # property with no traffic must not refetch them forever: advance to
        # the newest such day. (The window's end is always yesterday, so the
        # rule is applied to today - STALE_DAYS - 1.)
        settled = today_d - _dt.timedelta(days=STALE_DAYS + 1)
        if settled < start:
            return [], watermark_cursor
        new_cursor = min(end, settled).isoformat()
    if cut is not None and new_cursor > cut.isoformat():
        new_cursor = cut.isoformat()
    return [r for r in rows if r["date"] <= new_cursor], new_cursor
