"""Unit tests for runner/clavesa_bots.py, the shared web-analytics bot
classifier (ADR-043).

Stdlib only: crawlerdetect is not needed, every rule under test is one of the
module's own. The agents and IPs are from the tennis-courts launch day
(2026-11-16) unless said otherwise: the scanners that passed the old
user-agent rules, and the real phones that must stay people.

Run with: python3 tests/runner/test_clavesa_bots.py
"""

import sys
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "runner"))

import clavesa_bots as cb  # noqa: E402

# Real browsers: Vesa's iPhone (Safari 27 freezes the OS token at 18_x),
# a desktop Chrome, a Firefox, an Android Chrome.
IPHONE = ("Mozilla/5.0 (iPhone; CPU iPhone OS 18_7 like Mac OS X) AppleWebKit/605.1.15 "
          "(KHTML, like Gecko) Version/27.0 Mobile/15E148 Safari/604.1")
CHROME = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
          "Chrome/153.0.0.0 Safari/537.36")
FIREFOX = "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:156.0) Gecko/20100101 Firefox/156.0"
ANDROID = ("Mozilla/5.0 (Linux; Android 16; SM-S931B) AppleWebKit/537.36 (KHTML, like Gecko) "
           "Chrome/153.0.0.0 Mobile Safari/537.36")

# Phones on Finnish networks: Telia mobile and a home IPv6.
TELIA = "217.140.214.102"
HOME_V6 = "2a10:a5c0:fd:700:2c32:44e5:dd:4e05"


class UserAgent(unittest.TestCase):
    def test_real_browsers_are_people(self):
        for ua in (IPHONE, CHROME, FIREFOX, ANDROID):
            self.assertEqual(cb.ua_bot_name(ua), "", ua)

    def test_cloudfront_encoding_is_peeled(self):
        enc = IPHONE.replace(" ", "%20")
        self.assertEqual(cb.ua_bot_name(enc), "")
        self.assertEqual(cb.ua_bot_name("Mozilla/5.0%20(compatible;%20Googlebot/2.1)"), "Googlebot")

    def test_no_user_agent(self):
        for ua in (None, "", "-"):
            self.assertEqual(cb.ua_bot_name(ua), "no user agent")

    def test_named_crawlers_keep_their_name(self):
        self.assertEqual(cb.ua_bot_name("Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)"), "Googlebot")
        self.assertEqual(cb.ua_bot_name("Mozilla/5.0 AppleWebKit/537.36 (KHTML, like Gecko; compatible; ClaudeBot/1.0)"), "ClaudeBot")
        self.assertEqual(cb.ua_bot_name("python-requests/2.32"), "HTTP library")

    def test_automation_tokens(self):
        ua = CHROME.replace("Chrome/153", "HeadlessChrome/149")
        self.assertEqual(cb.ua_bot_name(ua), "headless browser")

    def test_site_token(self):
        ua = IPHONE + " tennis-courts-check"
        self.assertEqual(cb.ua_bot_name(ua), "")
        self.assertEqual(cb.ua_bot_name(ua, ("tennis-courts-check",)), "headless browser")

    def test_old_chrome(self):
        ua = CHROME.replace("Chrome/153.0.0.0", "Chrome/79.0.3945.79")
        self.assertEqual(cb.ua_bot_name(ua), "old browser")

    def test_playwright_iphone_descriptor(self):
        # iPhone 13 descriptor: iOS 15 with the bundled WebKit's Safari 27.
        ua = IPHONE.replace("18_7", "15_0").replace("Version/27.0", "Version/27.2")
        self.assertEqual(cb.ua_bot_name(ua), "headless browser")
        # Older Safari matches its iOS: 16.6 on iOS 16 is a person.
        ua16 = IPHONE.replace("18_7", "16_6_1").replace("Version/27.0", "Version/16.6")
        self.assertEqual(cb.ua_bot_name(ua16), "")

    def test_no_engine(self):
        self.assertEqual(cb.ua_bot_name("Mozilla/5.0 (iPhone)"), "headless browser")

    def test_bytes_repr(self):
        self.assertEqual(cb.ua_bot_name("b'Mozilla/5.0 (X11; Linux x86_64)'"), "HTTP library")


class ClientIP(unittest.TestCase):
    def test_launch_day_scanners(self):
        # GCP, AWS and hosting ranges, normal browser agents.
        for ip in ("34.123.170.104", "34.72.176.129", "34.213.36.153", "54.70.53.60",
                   "35.253.235.55", "104.197.69.115", "23.27.145.175", "152.39.228.114",
                   "103.4.250.10", "172.111.15.2"):
            self.assertTrue(cb.is_datacenter(ip), ip)
            self.assertEqual(cb.bot_name(CHROME, ip), "datacenter", ip)

    def test_curated_ranges(self):
        self.assertEqual(cb.bot_name(CHROME, "205.169.39.21"), "Scanner")
        self.assertEqual(cb.bot_name(CHROME, "142.111.99.39"), "datacenter")

    def test_ipv6_hoster(self):
        self.assertTrue(cb.is_datacenter("2a01:4f8:c17:1234::1"))  # Hetzner

    def test_phones_stay_people(self):
        self.assertFalse(cb.is_datacenter(TELIA))
        self.assertFalse(cb.is_datacenter(HOME_V6))
        self.assertEqual(cb.bot_name(IPHONE, TELIA), "")
        self.assertEqual(cb.bot_name(IPHONE, HOME_V6), "")

    def test_unparseable_ip_is_not_a_bot(self):
        for ip in (None, "", "-", "not-an-ip", "999.1.1.1"):
            self.assertFalse(cb.is_datacenter(ip), ip)
            self.assertEqual(cb.bot_name(IPHONE, ip), "")

    def test_user_agent_name_wins(self):
        ua = "Mozilla/5.0 (compatible; Googlebot/2.1)"
        self.assertEqual(cb.bot_name(ua, "34.123.170.104"), "Googlebot")

    def test_ranges_file_ships(self):
        # The generated list is in the runner tree and is not a stub.
        with open(cb.RANGES_V4) as f:
            lines = [l for l in f if l.strip() and not l.startswith("#")]
        self.assertGreater(len(lines), 10000)


if __name__ == "__main__":
    unittest.main(verbosity=1)
