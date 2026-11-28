"""Unit tests for the warm query server's idle watchdog (runner/runner.py).

Run with: python3 tests/runner/test_idle_watchdog.py

The warm server must stop on its own when its owner is gone: idle past the
limit means exit, a request in flight or recent use means stay, 0 means never.
A fake clock stands in for time; no Spark, no docker.
"""

from __future__ import annotations

import importlib.util
import os
import sys
import types
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "tests" / "runner"))


def _load_runner():
    from test_spark_liveness import _load_runner as load  # noqa: PLC0415

    return load()


class Clock:
    def __init__(self) -> None:
        self.t = 0.0

    def __call__(self) -> float:
        return self.t


class IdleWatchdogTest(unittest.TestCase):
    def setUp(self) -> None:
        self.r = _load_runner()
        self.clock = Clock()
        self.fired = []

    def wd(self, secs):
        return self.r._IdleWatchdog(secs, lambda: self.fired.append(1), clock=self.clock)

    def test_on_idle_holds_the_lock(self):
        # A request must not begin() between the idle decision and the exit.
        held = []
        w = self.r._IdleWatchdog(60, lambda: held.append(w._lock.locked()), clock=self.clock)
        self.clock.t = 60
        self.assertTrue(w.check())
        self.assertEqual(held, [True])

    def test_idle_fires(self):
        w = self.wd(60)
        self.clock.t = 59
        self.assertFalse(w.check())
        self.clock.t = 60
        self.assertTrue(w.check())
        self.assertEqual(self.fired, [1])

    def test_use_resets_timer(self):
        w = self.wd(60)
        self.clock.t = 50
        w.begin()
        w.end()
        self.clock.t = 100
        self.assertFalse(w.check())
        self.clock.t = 110
        self.assertTrue(w.check())

    def test_inflight_request_is_never_cut_off(self):
        w = self.wd(60)
        w.begin()
        self.clock.t = 10_000
        self.assertFalse(w.check())
        w.end()
        self.assertFalse(w.check())  # just finished: counts as use
        self.clock.t = 10_060
        self.assertTrue(w.check())

    def test_healthz_poll_is_not_use(self):
        w = self.wd(60)
        self.clock.t = 59
        w.begin()
        w.end(refresh=False)
        self.clock.t = 60
        self.assertTrue(w.check())

    def test_zero_disables(self):
        w = self.wd(0)
        self.clock.t = 10**9
        self.assertFalse(w.check())
        self.assertEqual(self.fired, [])

    def test_env_parsing(self):
        r = self.r
        key = "CLAVESA_QUERY_SERVER_IDLE_SECONDS"
        old = os.environ.pop(key, None)
        try:
            self.assertEqual(r._query_idle_seconds(), 1800.0)
            os.environ[key] = "45"
            self.assertEqual(r._query_idle_seconds(), 45.0)
            os.environ[key] = "0"
            self.assertEqual(r._query_idle_seconds(), 0.0)
            os.environ[key] = "junk"
            self.assertEqual(r._query_idle_seconds(), 1800.0)
        finally:
            os.environ.pop(key, None)
            if old is not None:
                os.environ[key] = old


if __name__ == "__main__":
    unittest.main()
