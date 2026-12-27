"""Gate G0.6: the shared test helpers test themselves (DEVELOPMENT_PLAN.md §10 P0, §11).

Every later gate relies on these helpers. A helper that never fails (for example
a leak check that cannot detect a leak) would silently make other tests useless.
"""

import hashlib
import os
import socket
import threading
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock

from tests import helpers
from tests.helpers import ThreadLeakCheck, free_port, make_random_file, sha256_file, slow, wait_until


class TestWaitUntil(unittest.TestCase):

    def test_returns_immediately_when_true(self):
        """G0.6: wait_until returns the condition's value at once when it is already true."""
        t0 = time.monotonic()
        self.assertEqual(wait_until(lambda: "ready", timeout=5), "ready")
        self.assertLess(time.monotonic() - t0, 0.05)

    def test_returns_soon_after_condition_becomes_true(self):
        """G0.6: wait_until returns within a few poll intervals after the condition turns true."""
        flag = threading.Event()
        timer = threading.Timer(0.2, flag.set)
        timer.start()
        self.addCleanup(timer.cancel)
        t0 = time.monotonic()
        self.assertTrue(wait_until(flag.is_set, timeout=5))
        elapsed = time.monotonic() - t0
        self.assertGreaterEqual(elapsed, 0.18)
        self.assertLess(elapsed, 0.4, "returned too late after the condition became true")

    def test_times_out_with_message(self):
        """G0.6: a condition that never becomes true raises TimeoutError on time, with the message."""
        t0 = time.monotonic()
        with self.assertRaises(TimeoutError) as ctx:
            wait_until(lambda: False, timeout=0.3, msg="the peer to appear")
        elapsed = time.monotonic() - t0
        self.assertGreaterEqual(elapsed, 0.3)
        self.assertLess(elapsed, 0.5)
        self.assertIn("the peer to appear", str(ctx.exception))
        self.assertIn("0.3", str(ctx.exception))

    def test_zero_timeout_checks_once(self):
        """G0.6: timeout=0 still evaluates the condition exactly once."""
        calls = []
        self.assertEqual(wait_until(lambda: calls.append(1) or 7, timeout=0), 7)
        calls.clear()
        with self.assertRaises(TimeoutError):
            wait_until(lambda: calls.append(1), timeout=0)
        self.assertEqual(len(calls), 1)

    def test_condition_errors_propagate(self):
        """G0.6: an exception inside the condition is raised, not swallowed or retried."""
        calls = []

        def broken():
            calls.append(1)
            raise KeyError("boom")

        with self.assertRaises(KeyError):
            wait_until(broken, timeout=5)
        self.assertEqual(len(calls), 1)


class TestThreadLeakCheck(unittest.TestCase):

    def _start_blocked_thread(self, name: str) -> threading.Event:
        release = threading.Event()
        t = threading.Thread(target=release.wait, name=name, daemon=True)
        t.start()
        self.addCleanup(t.join, 5)
        self.addCleanup(release.set)
        return release

    def test_detects_leaked_thread(self):
        """G0.6: ThreadLeakCheck fails, naming the thread, when a thread outlives the block."""
        with self.assertRaises(AssertionError) as ctx:
            with ThreadLeakCheck(grace_s=0.3):
                self._start_blocked_thread("leaky-worker")
        self.assertIn("leaky-worker", str(ctx.exception))

    def test_passes_when_thread_finishes_within_grace(self):
        """G0.6: a thread that finishes during the grace period is not a leak."""
        with ThreadLeakCheck(grace_s=2):
            release = self._start_blocked_thread("short-worker")
            threading.Timer(0.2, release.set).start()

    def test_ignores_threads_started_before(self):
        """G0.6: threads that already existed before the block are not reported."""
        self._start_blocked_thread("older-thread")
        with ThreadLeakCheck(grace_s=0.3):
            pass

    def test_does_not_hide_test_failure(self):
        """G0.6: if the block raises, that exception is kept (not replaced by a leak report)."""
        with self.assertRaises(ZeroDivisionError):
            with ThreadLeakCheck(grace_s=0.3):
                self._start_blocked_thread("leak-during-failure")
                1 / 0


class TestRandomFiles(unittest.TestCase):

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)

    def test_same_seed_same_content(self):
        """G0.6: same seed gives an identical file; a different seed gives a different file."""
        size = 3 * 1024 * 1024 + 17                     # several blocks plus a partial one
        a = make_random_file(self.dir / "a", size, seed=42)
        b = make_random_file(self.dir / "b", size, seed=42)
        c = make_random_file(self.dir / "c", size, seed=43)
        self.assertEqual(sha256_file(a), sha256_file(b))
        self.assertNotEqual(sha256_file(a), sha256_file(c))

    def test_exact_sizes(self):
        """G0.6: files have exactly the requested size, including 0 and block boundaries."""
        block = 1024 * 1024
        for size in (0, 1, block - 1, block, block + 1):
            with self.subTest(size=size):
                path = make_random_file(self.dir / f"f{size}", size, seed=1)
                self.assertEqual(os.path.getsize(path), size)
        with self.assertRaises(ValueError):
            make_random_file(self.dir / "neg", -1, seed=1)

    def test_sha256_file_matches_hashlib(self):
        """G0.6: sha256_file agrees with hashlib and with the known vector for b"abc"."""
        (self.dir / "abc").write_bytes(b"abc")
        self.assertEqual(sha256_file(self.dir / "abc"),
                         "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")
        (self.dir / "empty").write_bytes(b"")
        self.assertEqual(sha256_file(self.dir / "empty"), hashlib.sha256(b"").hexdigest())
        path = make_random_file(self.dir / "big", 2 * 1024 * 1024 + 5, seed=9)
        self.assertEqual(sha256_file(path), hashlib.sha256(path.read_bytes()).hexdigest())


class TestMisc(unittest.TestCase):

    def test_free_port_is_bindable(self):
        """G0.6: free_port returns a port that can be bound on 127.0.0.1 straight away."""
        port = free_port()
        self.assertTrue(1024 <= port <= 65535)
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(("127.0.0.1", port))

    def test_slow_decorator(self):
        """G0.6: @slow tests are skipped with PEERSYNC_FAST=1 and run otherwise."""
        ran = []

        class Sample(unittest.TestCase):
            @slow
            def test_x(self):
                ran.append(1)

        def run_sample() -> unittest.TestResult:
            result = unittest.TestResult()
            unittest.defaultTestLoader.loadTestsFromTestCase(Sample).run(result)
            return result

        with mock.patch.dict(os.environ, {helpers.FAST_ENV: "1"}):
            result = run_sample()
        self.assertEqual((len(result.skipped), ran), (1, []))
        with mock.patch.dict(os.environ, {helpers.FAST_ENV: "0"}):
            result = run_sample()
        self.assertEqual((len(result.skipped), ran), (0, [1]))
        self.assertTrue(getattr(Sample.test_x, "slow", False))


if __name__ == "__main__":
    unittest.main()
