#!/usr/bin/env python3
"""fake-google.py: plays Google for the search-console source tests.

    python3 scripts/fake-google.py <port>      serve on 0.0.0.0:<port>, print the port
    python3 scripts/fake-google.py --expect    print the expected totals as JSON

Point the runner at it with CLAVESA_GOOGLE_ENDPOINT=http://host.docker.internal:<port>.

Endpoints
  POST /token                    refresh_token grant. The refresh token
                                 "revoked" gets 400 {"error": "invalid_grant"};
                                 any other gets {"access_token": "fake-access-token"}.
  POST /webmasters/v3/sites/<site>/searchAnalytics/query
                                 needs "Authorization: Bearer fake-access-token".
                                 Reads dimensions, startDate, endDate,
                                 aggregationType, startRow and rowLimit.

The dataset (fixed, independent of the day the test runs)
  10 days: the days today-12 .. today-3 (day index 0..9). Nothing before or
  after (dataState final: the last 2 days are not final yet).
  3 pages p0..p2 (https://example.com/p0 ...), 2 countries (fin, usa: Google
  sends ISO 3166-1 alpha-3 in lowercase), 2 devices (MOBILE, DESKTOP).
  4 queries q0..q3. q0, q1, q2 are visible, one click and 10 impressions
  each in every (page, country, device) cell. q3 is "anonymized".
  Cell clicks C = 4 + (day + page + country + device) % 3, impressions
  10 * C + 5, position of a page cell 1 + page + 0.5 * device (the query q
  row adds 0.5 * q). Rows of a grouping are sums of cells, position
  weighted by impressions.

How it answers, as real Google does (measured on sc-domain:tienoo.com,
2026-11-01..2026-12-17: 132 clicks for date, date,page, date,country and
date,device; 41 for date,query and for date,page,country,device)
  Complete (anonymized q3 included): no query dimension, and page not
    combined with country or device. date, date,page, date,country,
    date,device.
  Incomplete (only q0..q2): any request with query, and page together
    with country or device (date,page,country,device loses q3 too).
  byProperty with a page dimension: HTTP 400, as Google.

Expected rows and totals (also from --expect)
  site grain:    10 rows   clicks 600   impressions 6600   (one row per day)
  page grain:    30 rows   clicks 600   impressions 6600   (date, page)
  country grain: 20 rows   clicks 600   impressions 6600   (date, country)
  device grain:  20 rows   clicks 600   impressions 6600   (date, device)
  query grain:   360 rows  clicks 360   impressions 3600   (3 visible queries)
  date,page,country,device byPage (the old page request): 120 rows,
    clicks 360, impressions 3600: the anonymized clicks are missing.
  hidden clicks 240 of 600 = 40% of the clicks (hidden share 0.4)
  distinct pages 3, countries 2, devices 2, queries 3 (in the query grain)
  per day, every day: site, page, country and device clicks 60,
    impressions 660; query-grain clicks 36 (12 cells; the 3-cycle covers
    every residue)
  A second import (watermark at today-3) returns no new rows.
"""

import json
import sys
import urllib.parse
from datetime import date, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DAYS = 10
LAST_OFFSET = 3  # last day with data is today - 3
PAGES = ["https://example.com/p0", "https://example.com/p1", "https://example.com/p2"]
COUNTRIES = ["fin", "usa"]
DEVICES = ["MOBILE", "DESKTOP"]
VISIBLE_QUERIES = ["q0 search console", "q1 clavesa", "q2 delta tables"]
TOKEN = "fake-access-token"


def first_day(today):
    return today - timedelta(days=LAST_OFFSET + DAYS - 1)


def cells(today):
    """Yield (day_date, day_idx, p, c, d, clicks, impressions, position)."""
    start = first_day(today)
    for di in range(DAYS):
        day = start + timedelta(days=di)
        for p in range(len(PAGES)):
            for c in range(len(COUNTRIES)):
                for d in range(len(DEVICES)):
                    clicks = 4 + (di + p + c + d) % 3
                    yield day, di, p, c, d, clicks, 10 * clicks + 5, 1.0 + p + 0.5 * d


def complete(dims):
    """True when Google keeps the anonymized queries in this grouping:
    no query, and page not combined with country or device."""
    if "query" in dims:
        return False
    return not ("page" in dims and ("country" in dims or "device" in dims))


def build_rows(today, dims, start, end, agg):
    """Rows for one query body, as Google would answer it."""
    acc = {}  # key tuple -> [clicks, impressions, position*impressions]
    for day, _di, p, c, d, clicks, imps, pos in cells(today):
        if not (start <= day <= end):
            continue
        values = {"date": day.isoformat(), "page": PAGES[p], "country": COUNTRIES[c], "device": DEVICES[d]}
        if not complete(dims):
            # anonymized q3 is never returned: only q0..q2, one click each
            for qi, q in enumerate(VISIBLE_QUERIES):
                v = dict(values, query=q)
                key = tuple(v[k] for k in dims)
                a = acc.setdefault(key, [0, 0, 0.0])
                qpos = pos + 0.5 * qi
                a[0] += 1
                a[1] += 10
                a[2] += qpos * 10
        else:
            key = tuple(values[k] for k in dims)
            a = acc.setdefault(key, [0, 0, 0.0])
            a[0] += clicks
            a[1] += imps
            a[2] += pos * imps
    out = []
    for key in sorted(acc):
        clicks, imps, wpos = acc[key]
        out.append({"keys": list(key), "clicks": clicks, "impressions": imps,
                    "ctr": clicks / imps if imps else 0.0,
                    "position": wpos / imps if imps else 0.0})
    return out


def expect(today):
    s, e = first_day(today), today
    grains = {
        "site": build_rows(today, ["date"], s, e, "byProperty"),
        "page": build_rows(today, ["date", "page"], s, e, "byPage"),
        "country": build_rows(today, ["date", "country"], s, e, "byProperty"),
        "device": build_rows(today, ["date", "device"], s, e, "byProperty"),
        "query": build_rows(today, ["date", "query", "page", "country", "device"], s, e, "byPage"),
        # the request shape before 2026-12-19, kept to show what it lost
        "page_country_device": build_rows(today, ["date", "page", "country", "device"], s, e, "byPage"),
    }

    def tot(rows):
        return {"rows": len(rows), "clicks": sum(r["clicks"] for r in rows),
                "impressions": sum(r["impressions"] for r in rows)}
    return {**{g: tot(r) for g, r in grains.items()},
            "first_day": first_day(today).isoformat(),
            "last_day": (today - timedelta(days=LAST_OFFSET)).isoformat()}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_a):
        pass

    def _send(self, code, obj):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(n) if n else b""
        path = urllib.parse.urlparse(self.path).path
        if path == "/token":
            form = urllib.parse.parse_qs(raw.decode())
            grant = form.get("grant_type", [""])[0]
            if grant == "authorization_code":
                # The connect flow's exchange: any code with a PKCE
                # verifier gets a refresh token ("bad-code" is refused).
                if not form.get("code_verifier", [""])[0] or form.get("code", [""])[0] == "bad-code":
                    return self._send(400, {"error": "invalid_grant"})
                return self._send(200, {"access_token": TOKEN, "refresh_token": "fake-refresh-token",
                                        "expires_in": 3599, "token_type": "Bearer"})
            if grant != "refresh_token":
                return self._send(400, {"error": "unsupported_grant_type"})
            if form.get("refresh_token", [""])[0] == "revoked":
                return self._send(400, {"error": "invalid_grant", "error_description": "Token has been expired or revoked."})
            return self._send(200, {"access_token": TOKEN, "expires_in": 3599, "token_type": "Bearer"})
        if path.startswith("/webmasters/v3/sites/") and path.endswith("/searchAnalytics/query"):
            if self.headers.get("Authorization") != "Bearer " + TOKEN:
                return self._send(401, {"error": {"code": 401, "message": "Invalid Credentials"}})
            try:
                body = json.loads(raw.decode() or "{}")
                start = date.fromisoformat(body["startDate"])
                end = date.fromisoformat(body["endDate"])
            except (ValueError, KeyError):
                return self._send(400, {"error": {"code": 400, "message": "bad request"}})
            dims = body.get("dimensions") or []
            if body.get("aggregationType") == "byProperty" and "page" in dims:
                return self._send(400, {"error": {"code": 400, "message": "Requests with aggregationType byProperty cannot group or filter by page."}})
            rows = build_rows(date.today(), dims, start, end, body.get("aggregationType", "auto"))
            s = int(body.get("startRow", 0))
            limit = int(body.get("rowLimit", 1000))
            rows = rows[s:s + limit]
            return self._send(200, {"rows": rows, "responseAggregationType": body.get("aggregationType", "auto")} if rows else {"responseAggregationType": "auto"})
        return self._send(404, {"error": {"code": 404, "message": "not found"}})


def main(argv):
    if len(argv) > 1 and argv[1] == "--expect":
        print(json.dumps(expect(date.today()), indent=2))
        return 0
    port = int(argv[1]) if len(argv) > 1 else 0
    srv = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    print(srv.server_address[1], flush=True)
    srv.serve_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
