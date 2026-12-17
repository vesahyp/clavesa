"""Unit tests for runner/clavesa_bots.py, the shared web-analytics bot
classifier (ADR-043).

Stdlib only: crawlerdetect is not needed, every rule under test is one of the
module's own. The agents and IPs are from the tennis-courts launch day
(2026-11-16) unless said otherwise: the scanners that passed the old
user-agent rules, and the real phones that must stay people.

Run with: python3 tests/runner/test_clavesa_bots.py
"""

import importlib.util
import sys
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "runner"))

import clavesa_bots as cb  # noqa: E402

_spec = importlib.util.spec_from_file_location("datacenter_ranges", REPO / "scripts" / "datacenter-ranges.py")
dr = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(dr)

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

    def test_old_chrome_needs_a_datacenter_ip(self):
        # An old kiosk or a locked-down work machine is a person; the same
        # agent from a hosting range is the launch-day scanner.
        ua = CHROME.replace("Chrome/153.0.0.0", "Chrome/79.0.3945.79")
        self.assertEqual(cb.ua_bot_name(ua), "")
        self.assertEqual(cb.bot_name(ua, TELIA), "")
        self.assertEqual(cb.ua_bot_name(ua, datacenter=True), "old browser")
        self.assertEqual(cb.bot_name(ua, "205.169.39.168"), "old browser")

    def test_playwright_iphone_descriptor(self):
        # iPhone 13 descriptor: iOS 15 with the bundled WebKit's Safari 27.
        ua = IPHONE.replace("18_7", "15_0").replace("Version/27.0", "Version/27.2")
        self.assertEqual(cb.ua_bot_name(ua), "headless browser")
        # Older Safari matches its iOS: 16.6 on iOS 16 is a person.
        ua16 = IPHONE.replace("18_7", "16_6_1").replace("Version/27.0", "Version/16.6")
        self.assertEqual(cb.ua_bot_name(ua16), "")

    def test_forged_old_edge(self):
        # Puppeteer on clavesa.dev from Google Cloud (2026-10): EdgeHTML's
        # "Edge/" token beside a Chrome newer than EdgeHTML ever sent.
        forged = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/125.0.6422.60 Safari/537.36 Edge/12.246")
        self.assertEqual(cb.ua_bot_name(forged), "headless browser")
        self.assertEqual(cb.bot_name(forged, TELIA), "headless browser")
        # The real old Edge (EdgeHTML 18 on Chrome/70), Chromium Edge (Edg/)
        # and Edge on iOS and Android stay people.
        for ua in (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/70.0.3538.102 Safari/537.36 Edge/18.18363",
            CHROME + " Edg/131.0.0.0",
            IPHONE.replace("Version/", "EdgiOS/131.0 Version/"),
            ANDROID + " EdgA/131.0.0.0",
        ):
            self.assertEqual(cb.ua_bot_name(ua), "", ua)

    def test_two_part_chrome_version(self):
        # Playwright on clavesa.dev (2026-12-12) sent Chrome/131.0: Chrome
        # and every Chromium browser write four parts.
        two = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
               "(KHTML, like Gecko) Chrome/131.0 Safari/537.36")
        self.assertEqual(cb.ua_bot_name(two), "headless browser")
        self.assertEqual(cb.bot_name(two, TELIA), "headless browser")
        for ua in (
            CHROME,
            CHROME.replace("Chrome/153.0.0.0", "Chrome/153.0.7012.85"),
            CHROME + " OPR/115.0.0.0",
            CHROME + " Edg/131.0.0.0",
            IPHONE.replace("Version/", "CriOS/131.0.6778.73 Version/"),
            IPHONE.replace("Version/", "EdgiOS/131.0 Version/"),
            ANDROID,
        ):
            self.assertEqual(cb.ua_bot_name(ua), "", ua)

    def test_no_engine(self):
        self.assertEqual(cb.ua_bot_name("Mozilla/5.0 (iPhone)"), "headless browser")

    def test_bytes_repr(self):
        self.assertEqual(cb.ua_bot_name("b'Mozilla/5.0 (X11; Linux x86_64)'"), "HTTP library")


# Consumer VPN exits in hosting ranges: Mullvad, Opera VPN, Google One VPN.
VPNS = ("185.65.134.1", "185.26.180.1", "34.0.0.1")
# iCloud Private Relay egress on Akamai, from Apple's egress list.
RELAY = ("172.225.10.1", "172.224.226.1", "172.226.0.1", "140.248.0.1", "146.75.128.1")
SAFARI_26 = ("Mozilla/5.0 (iPhone; CPU iPhone OS 18_6 like Mac OS X) AppleWebKit/605.1.15 "
             "(KHTML, like Gecko) Version/26.0 Mobile/15E148 Safari/604.1")


class ClientIP(unittest.TestCase):
    def test_launch_day_scanners_are_datacenter(self):
        # GCP, AWS and hosting ranges, normal browser agents.
        for ip in ("34.123.170.104", "34.72.176.129", "34.213.36.153", "54.70.53.60",
                   "35.253.235.55", "104.197.69.115", "23.27.145.175", "152.39.228.114",
                   "103.4.250.10", "172.111.15.2", "205.169.39.21", "142.111.99.39"):
            self.assertTrue(cb.is_datacenter(ip), ip)
            self.assertEqual(cb.classify(CHROME, ip), ("", True), ip)

    def test_icloud_private_relay_is_not_datacenter(self):
        for ip in RELAY:
            self.assertFalse(cb.is_datacenter(ip), ip)
            self.assertEqual(cb.bot_name(SAFARI_26, ip), "", ip)

    def test_a_datacenter_ip_alone_is_only_evidence_per_hit(self):
        # classify gives the hit's own evidence; the session decides.
        for ip in VPNS:
            self.assertTrue(cb.is_datacenter(ip), ip)
            self.assertEqual(cb.classify(CHROME, ip), ("", True), ip)

    def test_one_hit_without_a_session_keeps_the_v2_34_0_rule(self):
        # bot_name() sees one hit and no session: a datacenter IP is a bot.
        for ip in VPNS + ("34.123.170.104",):
            self.assertEqual(cb.bot_name(CHROME, ip), "datacenter", ip)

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

    def test_automation_ua_is_a_bot_from_any_ip(self):
        ua = CHROME.replace("Chrome/153", "HeadlessChrome/149")
        for ip in (TELIA, HOME_V6, "34.123.170.104"):
            self.assertEqual(cb.bot_name(ua, ip), "headless browser", ip)

    def test_user_agent_name_wins(self):
        ua = "Mozilla/5.0 (compatible; Googlebot/2.1)"
        self.assertEqual(cb.bot_name(ua, "34.123.170.104"), "Googlebot")

    def test_ranges_file_ships(self):
        # The generated list is in the runner tree and is not a stub.
        with open(cb.RANGES_V4) as f:
            lines = [l for l in f if l.strip() and not l.startswith("#")]
        self.assertGreater(len(lines), 10000)


class Session(unittest.TestCase):
    """The second signal for a datacenter IP (flag_bots runs it per session)."""

    def test_scanner_shape(self):
        # Launch day: one page view, the tracker's passive events, no input.
        self.assertTrue(cb.session_is_bot(True, 1, 0))
        self.assertTrue(cb.session_is_bot(True, 0, 0))  # vitals only

    def test_vpn_reader_is_a_person(self):
        # Several pages, or one page with a click or a scroll.
        self.assertFalse(cb.session_is_bot(True, 3, 0))
        self.assertFalse(cb.session_is_bot(True, 1, 2))

    def test_home_network_is_a_person(self):
        self.assertFalse(cb.session_is_bot(False, 1, 0))


class RangeScript(unittest.TestCase):
    """scripts/datacenter-ranges.py: the Apple cut and the guards."""

    def test_subtract(self):
        self.assertEqual(dr.subtract([[0, 99]], [[10, 19], [50, 59]]), [[0, 9], [20, 49], [60, 99]])
        self.assertEqual(dr.subtract([[0, 9], [20, 29]], [[5, 24]]), [[0, 4], [25, 29]])
        self.assertEqual(dr.subtract([[0, 9]], [[0, 9]]), [])
        self.assertEqual(dr.subtract([[0, 9]], []), [[0, 9]])

    def test_relay_cidr_is_cut(self):
        dc = dr.merge(dr.v4_ranges(["172.224.0.0/12"]))
        relay = dr.merge(dr.v4_ranges(["172.225.10.0/24", "2a02:26f7::/48"]))
        out = dr.subtract(dc, relay)
        x = int(__import__("ipaddress").ip_address("172.225.10.1"))
        self.assertFalse(any(s <= x <= e for s, e in out))
        self.assertEqual(sum(e - s + 1 for s, e in out), 2**20 - 256)

    def test_refuses_a_list_too_wide(self):
        # 1000 ranges that cover 16% of IPv4.
        step = 2**32 // 1000
        wide = [[i * step, i * step + int(step * 0.16)] for i in range(1000)]
        self.assertIn("over 15%", dr.check(wide))
        narrow = [[i * step, i * step + int(step * 0.05)] for i in range(1000)]
        self.assertEqual(dr.check(narrow), "")
        self.assertIn("only", dr.check(narrow[:10]))


if __name__ == "__main__":
    unittest.main(verbosity=1)
