"""flag_bots on real Spark, inside the runner image (make test-bots-spark).

test_clavesa_bots.py covers the rules with the standard library; this file
covers what only Spark shows: the columns flag_bots needs, the per-session
rule over a window, and the struct UDF. It imports the repo's
runner/clavesa_bots.py, not the copy baked into the image.

Run with: make test-bots-spark
"""

import contextlib
import io
import sys
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "runner"))

import clavesa_bots as cb  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

CHROME = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
          "Chrome/153.0.0.0 Safari/537.36")
OLD_CHROME = CHROME.replace("Chrome/153.0.0.0", "Chrome/79.0.3945.79")
HEADLESS = CHROME.replace("Chrome/153", "HeadlessChrome/149")
GCP = "34.123.170.104"      # a launch-day scanner (tennis, 2026-11-16)
MULLVAD = "185.65.134.1"    # a consumer VPN exit
HOME = "217.140.214.102"    # Telia mobile


class FlagBotsSpark(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[1]")
                     .config("spark.ui.enabled", "false")
                     .config("spark.sql.shuffle.partitions", "1")
                     .getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def raw(self, rows):
        """Raw CloudFront lines as tennis and podbay pass them: _c4, _c7,
        _c10 and no sid or e column."""
        return self.spark.createDataFrame(rows, ["_c4", "_c7", "_c10"]).withColumnRenamed("_c10", "ua")

    def test_raw_logs_without_session_columns(self):
        # tennis-courts and podbay call flag_bots(df, ua=, ip=, extra_tokens=)
        # on raw lines: no sid, no e. It must run, keep the v2.34.0 rule (a
        # datacenter IP alone is a bot) and say so.
        df = self.raw([(GCP, "/t.gif", CHROME), (HOME, "/t.gif", CHROME),
                       (GCP, "/t.gif", OLD_CHROME), (HOME, "/t.gif", HEADLESS)])
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            flagged = cb.flag_bots(df, ua="ua", ip="_c4", extra_tokens=("my-site-check",))
        # The skipped session rule is loud: one line in the run log.
        self.assertEqual(err.getvalue().count("WARNING clavesa_bots"), 1)
        self.assertIn("session=", err.getvalue())
        out = {(r["_c4"], r["ua"]): r for r in flagged.collect()}
        self.assertEqual(out[(GCP, CHROME)]["bot_name"], "datacenter")
        self.assertTrue(out[(GCP, CHROME)]["is_datacenter"])
        self.assertTrue(out[(GCP, CHROME)]["is_bot"])
        self.assertEqual(out[(HOME, CHROME)]["bot_name"], "")
        self.assertEqual(out[(GCP, OLD_CHROME)]["bot_name"], "old browser")
        self.assertEqual(out[(HOME, HEADLESS)]["bot_name"], "headless browser")

    def test_no_ip_column(self):
        df = self.spark.createDataFrame([(CHROME,), (HEADLESS,)], ["ua"])
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            out = cb.flag_bots(df, ua="ua", ip=None).collect()
        self.assertNotIn("WARNING clavesa_bots", err.getvalue())  # no IP, no IP rule to skip
        self.assertEqual(sorted(r["bot_name"] for r in out), ["", "headless browser"])
        self.assertTrue(all(r["is_datacenter"] is False for r in out))

    def test_session_rule(self):
        rows = [
            # s1: the scanner shape, one page, passive events only.
            ("s1", "session_start", GCP), ("s1", "pageview", GCP), ("s1", "lcp", GCP),
            # s2: a VPN reader, two pages.
            ("s2", "session_start", MULLVAD), ("s2", "pageview", MULLVAD), ("s2", "pageview", MULLVAD),
            # s3: one page from a VPN, with a scroll.
            ("s3", "pageview", MULLVAD), ("s3", "scroll", MULLVAD),
            # s4: one page from a VPN, with a site event the site names.
            ("s4", "pageview", MULLVAD), ("s4", "filter", MULLVAD),
            # s5: one page, nothing done, from home: a person.
            ("s5", "pageview", HOME),
        ]
        df = self.spark.createDataFrame([(s, e, ip, CHROME) for s, e, ip in rows], ["sid", "e", "c_ip", "ua"])
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            out = cb.flag_bots(df, session="sid", event="e", interaction_events=("filter",)).collect()
        self.assertNotIn("WARNING clavesa_bots", err.getvalue())
        bots = {r["sid"] for r in out if r["is_bot"]}
        self.assertEqual(bots, {"s1"})
        self.assertTrue(all(r["bot_name"] == "datacenter" for r in out if r["sid"] == "s1"))
        added = set(cb.flag_bots(df, session="sid", event="e").columns) - set(df.columns)
        self.assertEqual(added, {"bot_name", "is_bot", "is_datacenter"})

    def test_a_headless_window_on_a_datacenter_ip(self):
        # clavesa.dev, 2026-09 to 11: Puppeteer (800x600) clicked and
        # Playwright (1280x720) scrolled from cloud IPs. The same window from
        # home, or another window from a cloud IP, is a person.
        rows = [
            ("pup", "session_start", GCP, "800x600"), ("pup", "click", GCP, None),
            ("pw", "session_start", MULLVAD, "1280x720"), ("pw", "scroll", MULLVAD, None),
            ("pw", "pageview", MULLVAD, None), ("pw", "pageview", MULLVAD, None),
            ("home", "session_start", HOME, "1280x720"), ("home", "click", HOME, None),
            ("vpn", "session_start", MULLVAD, "1366x900"), ("vpn", "scroll", MULLVAD, None),
        ]
        df = self.spark.createDataFrame([(s, e, ip, CHROME, v) for s, e, ip, v in rows],
                                        "sid string, e string, c_ip string, ua string, vp string")
        out = cb.flag_bots(df, session="sid", event="e", viewport="vp").collect()
        self.assertEqual({r["sid"] for r in out if r["is_bot"]}, {"pup", "pw"})
        self.assertTrue(all(r["bot_name"] == "datacenter" for r in out if r["sid"] in ("pup", "pw")))
        # Without viewport= the clicks and scrolls make them people, as before.
        plain = cb.flag_bots(df, session="sid", event="e").collect()
        self.assertEqual({r["sid"] for r in plain if r["is_bot"]}, set())
        with self.assertRaises(ValueError):
            cb.flag_bots(df, viewport="vp")
        with self.assertRaises(ValueError):
            cb.flag_bots(df, session="sid", event="e", viewport="nope")

    def test_webdriver_makes_the_session_a_headless_browser(self):
        # The tracker sends wd=1 on session_start when navigator.webdriver
        # is true. clavesa.dev 2026-12-12: Playwright from a home-looking
        # IPv6 range sent a plain Chrome agent and its default window.
        rows = [
            ("pw", "session_start", HOME, "1"), ("pw", "pageview", HOME, None),
            ("pw", "click", HOME, None),
            ("cdp", "session_start", HOME, "true"), ("cdp", "scroll", HOME, None),
            ("me", "session_start", HOME, None), ("me", "click", HOME, None),
            ("no", "session_start", HOME, "0"), ("no", "scroll", HOME, None),
        ]
        df = self.spark.createDataFrame([(s, e, ip, CHROME, wd) for s, e, ip, wd in rows],
                                        "sid string, e string, c_ip string, ua string, wd string")
        out = cb.flag_bots(df, session="sid", event="e", webdriver="wd").collect()
        self.assertEqual({r["sid"] for r in out if r["is_bot"]}, {"pw", "cdp"})
        self.assertTrue(all(r["bot_name"] == "headless browser" for r in out if r["sid"] in ("pw", "cdp")))
        # Without a session the flag stays on its own hit.
        hits = cb.flag_bots(df, webdriver="wd", ip=None).collect()
        self.assertEqual(sum(r["is_bot"] for r in hits), 2)
        with self.assertRaises(ValueError):
            cb.flag_bots(df, session="sid", event="e", webdriver="nope")

    def test_a_session_that_loaded_no_page_is_no_visit(self):
        # kirja.tienoo.com 2026-12-18: a Playwright check's lcp and cls
        # escaped as its context closed, with no session_start or pageview.
        # A resumed app sends its own events and stays a person; so does an
        # old tracker's session that has session_start but no pageview.
        rows = [
            ("leak", "lcp"), ("leak", "cls"),
            ("closed", "session_end"), ("closed", "view"), ("closed", "displayed"),
            ("resumed", "tab"), ("resumed", "cls"),
            ("tapped", "click"), ("tapped", "session_end"),
            ("old", "session_start"), ("old", "lcp"),
            ("me", "session_start"), ("me", "pageview"),
        ]
        df = self.spark.createDataFrame([(s, e, HOME, CHROME) for s, e in rows],
                                        "sid string, e string, c_ip string, ua string")
        out = cb.flag_bots(df, session="sid", event="e").collect()
        self.assertEqual({r["sid"] for r in out if r["is_bot"]}, {"leak", "closed"})
        self.assertTrue(all(r["bot_name"] == "no page load" for r in out if r["sid"] in ("leak", "closed")))

    def test_email_click_is_no_interaction(self):
        # The tracker sends email_click at init on ?em=, with no input: a
        # scanner that fetches a campaign link sends it too (review of the
        # release after v2.34.2).
        rows = [("s1", "pageview"), ("s1", "email_click"),
                ("s2", "pageview"), ("s2", "email_click"), ("s2", "click")]
        df = self.spark.createDataFrame([(s, e, MULLVAD, CHROME) for s, e in rows], ["sid", "e", "c_ip", "ua"])
        out = cb.flag_bots(df, session="sid", event="e").collect()
        self.assertEqual({r["sid"] for r in out if r["is_bot"]}, {"s1"})

    def test_a_bot_user_agent_makes_the_whole_session_a_bot(self):
        # tennis 2026-12-16 (sid 3e94d743): HeadlessChrome sent
        # some beacons of a session and a plain Chrome agent the others. On
        # v2.34.1 the session was both bot rows and human rows.
        rows = [
            ("s1", "session_start", HOME, HEADLESS), ("s1", "pageview", HOME, CHROME),
            ("s1", "click", HOME, CHROME), ("s1", "pageview", HOME, CHROME),
            # s2: a person on the same network, not touched by s1.
            ("s2", "pageview", HOME, CHROME), ("s2", "scroll", HOME, CHROME),
        ]
        df = self.spark.createDataFrame(rows, ["sid", "e", "c_ip", "ua"])
        out = cb.flag_bots(df, session="sid", event="e").collect()
        s1 = [r for r in out if r["sid"] == "s1"]
        self.assertEqual({r["bot_name"] for r in s1}, {"headless browser"})
        self.assertTrue(all(r["is_bot"] for r in s1))
        self.assertTrue(all(r["bot_name"] == "" for r in out if r["sid"] == "s2"))

    def test_only_automation_spreads_to_the_session(self):
        # Review of v2.34.2: a missing agent or an IP-dependent old Chrome on
        # one hit must not make a person's session a bot, and a session with
        # an automation hit has one bot_name on every row.
        rows = [
            ("n", "pageview", HOME, CHROME), ("n", "click", HOME, CHROME), ("n", "pageview", HOME, None),
            ("o", "pageview", GCP, OLD_CHROME), ("o", "pageview", HOME, OLD_CHROME),
            ("o", "click", HOME, OLD_CHROME),
            ("m", "pageview", HOME, HEADLESS), ("m", "click", HOME, "Googlebot/2.1"),
            ("m", "scroll", HOME, CHROME),
        ]
        df = self.spark.createDataFrame(rows, "sid string, e string, c_ip string, ua string")
        out = cb.flag_bots(df, session="sid", event="e").collect()
        names = {}
        for r in out:
            names.setdefault(r["sid"], []).append(r["bot_name"])
        self.assertEqual(sorted(names["n"]), ["", "", "no user agent"])
        self.assertEqual(sorted(names["o"]), ["", "", "old browser"])
        self.assertEqual(set(names["m"]), {"headless browser"})

    def test_an_empty_session_id_is_no_session(self):
        # tennis parses the query with keep_blank_values, so sid= gives "".
        # Such hits are not one session, and they get the v2.34.0 rule.
        rows = [("", "pageview", HOME, CHROME), ("", "click", HOME, CHROME),
                ("", "pageview", HOME, HEADLESS), ("", "pageview", GCP, CHROME)]
        df = self.spark.createDataFrame(rows, "sid string, e string, c_ip string, ua string")
        got = {(r["c_ip"], r["ua"], r["e"]): r["bot_name"]
               for r in cb.flag_bots(df, session="sid", event="e").collect()}
        self.assertEqual(got[(HOME, CHROME, "pageview")], "")
        self.assertEqual(got[(HOME, CHROME, "click")], "")
        self.assertEqual(got[(HOME, HEADLESS, "pageview")], "headless browser")
        self.assertEqual(got[(GCP, CHROME, "pageview")], "datacenter")

    def test_rows_with_no_session_keep_the_v2_34_0_rule(self):
        # tennis builds sid on beacons only: a page request has sid null. A
        # datacenter page fetch with a browser agent is a bot (325 crawl rows
        # in 31 days were people on v2.34.1).
        rows = [
            (None, None, GCP, CHROME),      # datacenter page fetch: a bot
            (None, None, HOME, CHROME),     # a person's page request
            (None, None, MULLVAD, CHROME),  # no session, so no second signal
            (None, None, HOME, HEADLESS),   # a bot user agent, as always
            # A VPN reader with a session stays a person, and a null sid
            # does not join the rows above into one session.
            ("s1", "pageview", MULLVAD, CHROME), ("s1", "pageview", MULLVAD, CHROME),
        ]
        df = self.spark.createDataFrame(rows, "sid string, e string, c_ip string, ua string")
        out = cb.flag_bots(df, session="sid", event="e").collect()
        got = {(r["sid"], r["c_ip"], r["ua"]): r["bot_name"] for r in out}
        self.assertEqual(got[(None, GCP, CHROME)], "datacenter")
        self.assertEqual(got[(None, HOME, CHROME)], "")
        self.assertEqual(got[(None, MULLVAD, CHROME)], "datacenter")
        self.assertEqual(got[(None, HOME, HEADLESS)], "headless browser")
        self.assertEqual(got[("s1", MULLVAD, CHROME)], "")

    def test_a_named_column_that_is_missing_is_an_error(self):
        df = self.raw([(GCP, "/t.gif", CHROME)])
        with self.assertRaises(ValueError):
            cb.flag_bots(df, ua="ua", ip="_c4", session="sid", event="e")
        with self.assertRaises(ValueError):
            cb.flag_bots(df.withColumn("sid", df["_c7"]), ua="ua", ip="_c4", session="sid")


if __name__ == "__main__":
    unittest.main(verbosity=1)
