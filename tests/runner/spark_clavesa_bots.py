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

    def test_a_named_column_that_is_missing_is_an_error(self):
        df = self.raw([(GCP, "/t.gif", CHROME)])
        with self.assertRaises(ValueError):
            cb.flag_bots(df, ua="ua", ip="_c4", session="sid", event="e")
        with self.assertRaises(ValueError):
            cb.flag_bots(df.withColumn("sid", df["_c7"]), ua="ua", ip="_c4", session="sid")


if __name__ == "__main__":
    unittest.main(verbosity=1)
