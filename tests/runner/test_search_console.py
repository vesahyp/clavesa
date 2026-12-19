"""Unit tests for runner/search_console.py against a fake Google (a local
http.server reached through CLAVESA_GOOGLE_ENDPOINT). Stdlib only: no Spark.

Run with: python3 tests/runner/test_search_console.py
"""

from __future__ import annotations

import datetime as dt
import importlib.util
import json
import os
import sys
import tempfile
import threading
import unittest
import urllib.parse
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("search_console", REPO / "runner" / "search_console.py")
gsc = importlib.util.module_from_spec(spec)
sys.modules["search_console"] = gsc
spec.loader.exec_module(gsc)

SECRET = {"client_id": "CID-xyz", "client_secret": "CSEC-xyz", "refresh_token": "RTOK-xyz"}
ACCESS = "ATOK-xyz"
TODAY = dt.date(2026, 12, 16)


class Fake:
    """State shared with the handler."""

    def __init__(self):
        self.requests: list[dict] = []
        self.token_error: str | None = None
        self.api_status = 200
        self.api_body: bytes = b""
        self.site_rows: dict[str, list] = {}  # date -> rows
        self.big_page = 0  # when > 0, page-grain returns this many rows
        self.quota_day: str | None = None  # query-grain request for this day gets 429


def make_handler(fake: Fake):
    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _send(self, code, obj):
            body = obj if isinstance(obj, bytes) else json.dumps(obj).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            n = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(n)
            if self.path == "/token":
                form = urllib.parse.parse_qs(raw.decode())
                fake.requests.append({"path": "/token", "form": {k: v[0] for k, v in form.items()}})
                if fake.token_error:
                    return self._send(400, {"error": fake.token_error})
                return self._send(200, {"access_token": ACCESS, "expires_in": 3600})
            body = json.loads(raw)
            fake.requests.append({"path": self.path, "body": body, "auth": self.headers.get("Authorization")})
            if fake.api_status != 200:
                return self._send(fake.api_status, fake.api_body)
            dims = body["dimensions"]
            if "query" in dims and body["startDate"] == fake.quota_day:
                return self._send(429, {"error": {"code": 429, "message": "Search Analytics load quota exceeded."}})
            start, end = body["startDate"], body["endDate"]
            d0, d1 = dt.date.fromisoformat(start), dt.date.fromisoformat(end)
            days = []
            d = d0
            while d <= d1:
                days.append(d.isoformat())
                d += dt.timedelta(days=1)
            rows = []
            if dims == ["date"]:
                days = [x for x in days if x in fake.site_rows]
                rows = [{"keys": [x], "clicks": 2, "impressions": 20, "ctr": 0.1, "position": 3.5} for x in days]
            elif dims == ["date", "page"]:
                if fake.big_page:
                    total = fake.big_page
                    s = body["startRow"]
                    k = min(body["rowLimit"], total - s)
                    rows = [{"keys": [days[0], f"/p{s + i}"], "clicks": 1, "impressions": 2, "ctr": 0.5, "position": 1.0}
                            for i in range(max(k, 0))]
                else:
                    rows = [{"keys": [x, "/a"], "clicks": 2, "impressions": 20, "ctr": 0.1, "position": 4.0}
                            for x in days if x in fake.site_rows]
            elif dims == ["date", "country"]:
                rows = [{"keys": [x, "fin"], "clicks": 2, "impressions": 20, "ctr": 0.1, "position": 4.0}
                        for x in days if x in fake.site_rows]
            elif dims == ["date", "device"]:
                rows = [{"keys": [x, "DESKTOP"], "clicks": 2, "impressions": 20, "ctr": 0.1, "position": 4.0}
                        for x in days if x in fake.site_rows]
            elif "query" in dims:
                rows = [{"keys": [x, "tennis", "/a", "fin", "DESKTOP"], "clicks": 1, "impressions": 3, "ctr": 0.3, "position": 2.0}
                        for x in days]
            else:
                return self._send(400, {"error": {"message": f"unexpected dimensions {dims}"}})
            self._send(200, {"rows": rows})

    return H


class SearchConsoleTest(unittest.TestCase):
    def setUp(self):
        self.fake = Fake()
        self.srv = HTTPServer(("127.0.0.1", 0), make_handler(self.fake))
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.old = os.environ.get("CLAVESA_GOOGLE_ENDPOINT")
        os.environ["CLAVESA_GOOGLE_ENDPOINT"] = f"http://127.0.0.1:{self.srv.server_port}"
        self.tmp = tempfile.NamedTemporaryFile("w", suffix=".secret", delete=False)
        self.tmp.write(json.dumps(SECRET) + "\n")
        self.tmp.close()
        self.desc = {"kind": "search_console", "site_url": "sc-domain:tienoo.com", "search_type": "web",
                     "start_from": "all", "credentials": {"kind": "google-oauth", "secret": "file:" + self.tmp.name}}

    def tearDown(self):
        self.srv.shutdown()
        self.srv.server_close()
        os.unlink(self.tmp.name)
        if self.old is None:
            os.environ.pop("CLAVESA_GOOGLE_ENDPOINT", None)
        else:
            os.environ["CLAVESA_GOOGLE_ENDPOINT"] = self.old

    def api(self):
        return [r for r in self.fake.requests if r["path"] != "/token"]

    def set_days(self, *days):
        self.fake.site_rows = {d: [] for d in days}

    def test_token_refresh_and_grains(self):
        self.set_days("2026-12-13", "2026-12-14")
        rows, cur = gsc.fetch(self.desc, "2026-12-12", TODAY)
        tok = self.fake.requests[0]
        self.assertEqual(tok["form"]["grant_type"], "refresh_token")
        self.assertEqual(tok["form"]["refresh_token"], "RTOK-xyz")
        self.assertEqual(tok["form"]["client_id"], "CID-xyz")
        self.assertTrue(all(r["auth"] == "Bearer " + ACCESS for r in self.api()))
        self.assertIn("/webmasters/v3/sites/sc-domain%3Atienoo.com/searchAnalytics/query", self.api()[0]["path"])
        by = {}
        for r in self.api():
            by.setdefault(tuple(r["body"]["dimensions"]), []).append(r["body"])
        site = by[("date",)][0]
        self.assertEqual(site["aggregationType"], "byProperty")
        self.assertEqual(site["dataState"], "final")
        self.assertEqual(site["type"], "web")
        self.assertEqual(site["rowLimit"], 25000)
        # exactly these request shapes: page is never combined with
        # country or device outside the query grain (Google drops the
        # anonymized queries from such a request)
        self.assertEqual(set(by), {("date",), ("date", "page"), ("date", "country"), ("date", "device"),
                                   ("date", "query", "page", "country", "device")})
        self.assertEqual([b["aggregationType"] for b in by[("date", "page")]], ["byPage"])
        self.assertEqual([b["aggregationType"] for b in by[("date", "country")]], ["byProperty"])
        self.assertEqual([b["aggregationType"] for b in by[("date", "device")]], ["byProperty"])
        for dims in (("date", "page"), ("date", "country"), ("date", "device")):
            self.assertEqual((by[dims][0]["startDate"], by[dims][0]["endDate"]), ("2026-12-13", "2026-12-15"))
        qs = by[("date", "query", "page", "country", "device")]
        self.assertEqual(qs[0]["aggregationType"], "byPage")
        # query grain: one request per day, 2026-12-13 .. 2026-12-15
        self.assertEqual([(q["startDate"], q["endDate"]) for q in qs],
                         [("2026-12-13",) * 2, ("2026-12-14",) * 2, ("2026-12-15",) * 2])
        grains = {r["grain"] for r in rows}
        self.assertEqual(grains, {"site", "page", "country", "device", "query"})
        nulls = {g: [(r["query"], r["page"], r["country"], r["device"]) for r in rows if r["grain"] == g][0]
                 for g in ("page", "country", "device")}
        self.assertEqual(nulls, {"page": (None, "/a", None, None), "country": (None, None, "fin", None),
                                 "device": (None, None, None, "DESKTOP")})
        s = [r for r in rows if r["grain"] == "site"][0]
        self.assertEqual(set(s), set(gsc.COLUMNS))
        self.assertEqual((s["query"], s["page"], s["country"], s["device"]), (None,) * 4)
        self.assertEqual((s["clicks"], s["impressions"], s["ctr"], s["position"], s["search_type"]), (2, 20, 0.1, 3.5, "web"))
        q = [r for r in rows if r["grain"] == "query"][0]
        self.assertEqual((q["query"], q["page"], q["country"], q["device"]), ("tennis", "/a", "fin", "DESKTOP"))
        self.assertIsInstance(q["clicks"], int)

    def test_quota_keeps_complete_days(self):
        # 429 on the query request of 2026-12-14: the run keeps 12-13 in
        # every grain, drops 12-14 and 12-15, and the cursor says 12-13, so
        # the next run starts at 12-14.
        self.set_days("2026-12-13", "2026-12-14", "2026-12-15")
        self.fake.quota_day = "2026-12-14"
        sleep, gsc.time.sleep = gsc.time.sleep, lambda s: None
        try:
            rows, cur = gsc.fetch(self.desc, "2026-12-12", TODAY)
        finally:
            gsc.time.sleep = sleep
        self.assertEqual(cur, "2026-12-13")
        self.assertEqual({r["date"] for r in rows}, {"2026-12-13"})
        self.assertEqual({r["grain"] for r in rows}, {"site", "page", "country", "device", "query"})
        # three tries of the 12-14 query request, then no request for 12-15
        qdays = [r["body"]["startDate"] for r in self.api() if "query" in r["body"]["dimensions"]]
        self.assertEqual(qdays, ["2026-12-13"] + ["2026-12-14"] * 3)
        self.fake.quota_day = None
        rows2, cur2 = gsc.fetch(self.desc, cur, TODAY)
        self.assertEqual(cur2, "2026-12-15")
        self.assertEqual({r["date"] for r in rows2}, {"2026-12-14", "2026-12-15"})

    def test_quota_on_first_day_fails(self):
        self.set_days("2026-12-13", "2026-12-14")
        self.fake.quota_day = "2026-12-13"
        sleep, gsc.time.sleep = gsc.time.sleep, lambda s: None
        try:
            with self.assertRaises(gsc.QuotaError) as cm:
                gsc.fetch(self.desc, "2026-12-12", TODAY)
        finally:
            gsc.time.sleep = sleep
        self.assertIn("15 minutes", str(cm.exception))

    def test_cursor_drops_partial_last_day(self):
        # site rows only to 12-14; 12-15 (yesterday) has query rows but no site row
        self.set_days("2026-12-13", "2026-12-14")
        rows, cur = gsc.fetch(self.desc, "2026-12-12", TODAY)
        self.assertEqual(cur, "2026-12-14")
        self.assertEqual(max(r["date"] for r in rows), "2026-12-14")
        self.assertNotIn("2026-12-15", {r["date"] for r in rows})

    def test_first_run_window_486_days(self):
        self.set_days()
        gsc.fetch(self.desc, None, TODAY)
        site = [r["body"] for r in self.api() if r["body"]["dimensions"] == ["date"]][0]
        self.assertEqual(site["startDate"], (TODAY - dt.timedelta(days=486)).isoformat())
        self.assertEqual(site["endDate"], "2026-12-15")

    def test_start_from_date(self):
        self.set_days()
        self.desc["start_from"] = "2026-12-01"
        gsc.fetch(self.desc, None, TODAY)
        site = [r["body"] for r in self.api() if r["body"]["dimensions"] == ["date"]][0]
        self.assertEqual(site["startDate"], "2026-12-01")

    def test_cursor_window(self):
        self.set_days("2026-12-14")
        gsc.fetch(self.desc, "2026-12-10", TODAY)
        site = [r["body"] for r in self.api() if r["body"]["dimensions"] == ["date"]][0]
        self.assertEqual((site["startDate"], site["endDate"]), ("2026-12-11", "2026-12-15"))

    def test_nothing_to_import(self):
        rows, cur = gsc.fetch(self.desc, "2026-12-15", TODAY)
        self.assertEqual((rows, cur), ([], "2026-12-15"))
        self.assertEqual(self.fake.requests, [])

    def test_empty_recent_window_keeps_cursor(self):
        self.set_days()
        rows, cur = gsc.fetch(self.desc, "2026-12-12", TODAY)
        self.assertEqual((rows, cur), ([], "2026-12-12"))

    def test_empty_old_window_advances(self):
        self.set_days()
        # window 2026-10-02..2026-12-15 has no site rows: advance to today-8
        rows, cur = gsc.fetch(self.desc, "2026-10-01", TODAY)
        self.assertEqual(cur, "2026-12-08")
        self.assertEqual([r for r in rows if r["grain"] == "site"], [])

    def test_pagination(self):
        self.set_days("2026-12-14")
        self.fake.big_page = 25001
        rows, cur = gsc.fetch(self.desc, "2026-12-13", TODAY)
        pages = [r["body"] for r in self.api() if r["body"]["dimensions"] == ["date", "page"]]
        self.assertEqual([p["startRow"] for p in pages], [0, 25000])
        self.assertEqual(len([r for r in rows if r["grain"] == "page"]), 25001)

    def test_preview_limits_window(self):
        self.set_days()
        gsc.fetch(self.desc, None, TODAY, preview=True)
        site = [r["body"] for r in self.api() if r["body"]["dimensions"] == ["date"]][0]
        self.assertEqual(site["startDate"], (TODAY - dt.timedelta(days=7)).isoformat())

    def test_invalid_grant(self):
        self.fake.token_error = "invalid_grant"
        with self.assertRaises(RuntimeError) as cm:
            gsc.fetch(self.desc, None, TODAY)
        msg = str(cm.exception)
        self.assertIn("clavesa credential connect-google", msg)
        self.assertIn("Testing", msg)
        self.assertIn("7 days", msg)
        self.assert_no_tokens(msg)

    def test_service_disabled(self):
        self.fake.api_status = 403
        self.fake.api_body = json.dumps({"error": {"code": 403, "status": "PERMISSION_DENIED", "message": "Search Console API has not been used in project 1 before or it is disabled.",
            "details": [{"reason": "SERVICE_DISABLED", "metadata": {"activationUrl": "https://console.developers.google.com/apis/api/searchconsole.googleapis.com/overview?project=1"}}]}}).encode()
        with self.assertRaises(RuntimeError) as cm:
            gsc.fetch(self.desc, None, TODAY)
        msg = str(cm.exception)
        self.assertIn("not enabled", msg)
        self.assertIn("https://console.developers.google.com/apis/api/searchconsole.googleapis.com/overview?project=1", msg)
        self.assert_no_tokens(msg)

    def test_other_api_error_has_no_tokens(self):
        self.fake.api_status = 400
        self.fake.api_body = b'{"error": {"message": "bad"}}'
        with self.assertRaises(RuntimeError) as cm:
            gsc.fetch(self.desc, None, TODAY)
        self.assertIn("HTTP 400", str(cm.exception))
        self.assert_no_tokens(str(cm.exception))

    def test_bad_secret_json_has_no_secret(self):
        with open(self.tmp.name, "w") as f:
            f.write("not json RTOK-xyz")
        with self.assertRaises(RuntimeError) as cm:
            gsc.fetch(self.desc, None, TODAY)
        self.assert_no_tokens(str(cm.exception))

    def assert_no_tokens(self, msg):
        for t in ("RTOK-xyz", "CSEC-xyz", ACCESS):
            self.assertNotIn(t, msg)


# scripts/fake-google.py, the fake the cookbook e2e uses: it drops the
# anonymized queries as real Google does (any request with query, and
# page combined with country or device).
fspec = importlib.util.spec_from_file_location("fake_google", REPO / "scripts" / "fake-google.py")
fake_google = importlib.util.module_from_spec(fspec)
fspec.loader.exec_module(fake_google)


class FakeGoogleTotalsTest(unittest.TestCase):
    """The grains against the modelled Google: site, page, country and
    device keep every click; the query grain does not."""

    def setUp(self):
        self.srv = HTTPServer(("127.0.0.1", 0), fake_google.Handler)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.old = os.environ.get("CLAVESA_GOOGLE_ENDPOINT")
        os.environ["CLAVESA_GOOGLE_ENDPOINT"] = f"http://127.0.0.1:{self.srv.server_port}"
        self.today = dt.date.today()  # the fake's dataset is relative to its own today
        self.desc = {"kind": "search_console", "site_url": "sc-domain:example.com", "search_type": "web",
                     "start_from": fake_google.first_day(self.today).isoformat(),
                     "credentials": {"kind": "google-oauth", "secret": "env:GSC_FAKE_SECRET"}}

    def tearDown(self):
        self.srv.shutdown()
        self.srv.server_close()
        if self.old is None:
            os.environ.pop("CLAVESA_GOOGLE_ENDPOINT", None)
        else:
            os.environ["CLAVESA_GOOGLE_ENDPOINT"] = self.old

    def resolve(self, _ref):
        return json.dumps({"client_id": "c", "client_secret": "s", "refresh_token": "r"})

    def totals(self, rows):
        out = {}
        for r in rows:
            t = out.setdefault(r["grain"], [0, 0, 0])
            t[0] += 1
            t[1] += r["clicks"]
            t[2] += r["impressions"]
        return {g: tuple(v) for g, v in out.items()}

    def test_complete_grains_agree_query_lower(self):
        rows, cur = gsc.fetch(self.desc, None, self.today, resolve_secret=self.resolve)
        self.assertEqual(cur, (self.today - dt.timedelta(days=3)).isoformat())
        t = self.totals(rows)
        self.assertEqual(t, {"site": (10, 600, 6600), "page": (30, 600, 6600), "country": (20, 600, 6600),
                             "device": (20, 600, 6600), "query": (360, 360, 3600)})
        self.assertAlmostEqual(1 - t["query"][1] / t["site"][1], 0.4)
        exp = fake_google.expect(self.today)
        for g in ("site", "page", "country", "device", "query"):
            self.assertEqual(t[g], (exp[g]["rows"], exp[g]["clicks"], exp[g]["impressions"]), g)

    def test_old_page_request_loses_anonymized_clicks(self):
        # The page grain before 2026-12-19 asked date,page,country,device
        # byPage. Against a Google that drops anonymized queries there, its
        # clicks fall to the query level, so a page grain built that way
        # does not match the site grain.
        s, e = fake_google.first_day(self.today), self.today
        old = fake_google.build_rows(self.today, ["date", "page", "country", "device"], s, e, "byPage")
        site = fake_google.build_rows(self.today, ["date"], s, e, "byProperty")
        self.assertEqual(sum(r["clicks"] for r in site), 600)
        self.assertEqual(sum(r["clicks"] for r in old), 360)
        # and the runner does not ask that shape outside the query grain
        self.assertNotIn(["date", "page", "country", "device"], [dims for _g, dims, _a in gsc.GRAINS])

    def test_by_property_with_page_is_refused(self):
        # as Google: page needs byPage
        tok = gsc._access_token(self.resolve(""))
        with self.assertRaises(RuntimeError) as cm:
            gsc._query(tok, "sc-domain:example.com", {"startDate": self.today.isoformat(), "endDate": self.today.isoformat(),
                                                       "dimensions": ["date", "page"], "aggregationType": "byProperty"})
        self.assertIn("HTTP 400", str(cm.exception))


if __name__ == "__main__":
    unittest.main()
