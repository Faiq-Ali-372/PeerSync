"""Gate G9: the upload rate limiter (DEVELOPMENT_PLAN.md §10 P9)."""

import dataclasses
import sys
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

from peersync.events import TRANSFER_DONE
from peersync.rate_limit import TokenBucket, parse_rate
from tests.helpers import FAST, SMALL, DownloadTestCase, local_cluster, make_random_file, sha256_file, slow, wait_until

MB = 1_000_000


def measure(bucket: TokenBucket, piece: int, seconds: float) -> list[tuple[float, int]]:
    """Consume pieces for some seconds. Returns (time, bytes) for each, starting with (start, 0)."""
    start = time.monotonic()
    grants = [(start, 0)]
    while grants[-1][0] - start < seconds:
        bucket.consume(piece)
        grants.append((time.monotonic(), piece))
    return grants


def rate_of(grants) -> float:
    return sum(n for _, n in grants) / (grants[-1][0] - grants[0][0])


class TestTokenBucket(unittest.TestCase):

    def assertRate(self, measured, expected, tolerance):
        self.assertAlmostEqual(measured / expected, 1, delta=tolerance, msg=f"{measured / MB:.3f} MB/s")

    def test_accuracy(self):
        """G9.1: at 0.5, 1, 5 and 20 MB/s the measured rate over 3 s is within 10%, for small and large pieces."""
        cases = [(rate * MB, piece) for rate in (0.5, 1, 5, 20) for piece in (int(rate * MB / 100), 262_144)]
        with ThreadPoolExecutor(len(cases)) as pool:        # independent buckets, so all at the same time
            jobs = [pool.submit(measure, TokenBucket(rate, rate * 0.1), piece, 3) for rate, piece in cases]
            for (rate, piece), job in zip(cases, jobs):
                with self.subTest(rate=rate, piece=piece):
                    self.assertRate(rate_of(job.result(10)), rate, 0.10)

    @slow
    def test_no_drift(self):
        """G9.2: over 30 s at 2 MB/s the rate stays within 5%, also in the last 10 s alone."""
        grants = measure(TokenBucket(2 * MB, 0.2 * MB), 50_000, 30)
        self.assertRate(rate_of(grants), 2 * MB, 0.05)
        last = [g for g in grants if g[0] >= grants[-1][0] - 10]
        self.assertRate(rate_of([(last[0][0], 0), *last[1:]]), 2 * MB, 0.05)

    def test_shared_between_threads(self):
        """G9.3: 4 threads share one limit: the total is within 10%, never above it for long, and shared fairly."""
        rate, burst = 4 * MB, 0.4 * MB
        bucket, start = TokenBucket(rate, burst), threading.Barrier(4)

        def run(_):
            start.wait(5)
            return measure(bucket, 40_000, 3)

        with ThreadPoolExecutor(4) as pool:
            per_thread = list(pool.map(run, range(4), timeout=15))
        begin = min(g[0][0] for g in per_thread)
        grants = sorted(grant for g in per_thread for grant in g[1:])
        self.assertRate(rate_of([(begin, 0), *grants]), rate, 0.10)
        for g in per_thread:
            self.assertRate(rate_of(g), rate / 4, 0.20)
        # In every stretch of time, not only on average. 50 ms: Windows may wake a thread late.
        total, points = 0, [(begin, 0)]
        for t, n in grants:
            total += n
            points.append((t, total))
        for i in range(0, len(points), 5):
            for t, total in points[i + 1:]:
                allowed = burst + rate * (t - points[i][0] + 0.05)
                self.assertLessEqual(total - points[i][1], allowed + 40_000)

    def test_no_token_lost(self):
        """G9.3: 8 threads take 80,000 tokens as fast as they can, and every single one is counted."""
        stopping = threading.Event()
        stopping.set()                              # so nobody really waits
        bucket, start = TokenBucket(0.001, 1, stopping), threading.Barrier(8)

        def run(_):
            start.wait(5)
            for _ in range(10_000):
                bucket.consume(1)

        interval = sys.getswitchinterval()
        self.addCleanup(sys.setswitchinterval, interval)
        sys.setswitchinterval(1e-6)                 # switch threads as often as possible
        with ThreadPoolExecutor(8) as pool:
            list(pool.map(run, range(8), timeout=30))
        self.assertAlmostEqual(bucket._tokens, 1 - 80_000, delta=0.5)

    def test_request_bigger_than_burst(self):
        """G9.4: consume(3 x burst) takes (3 - 1) x burst / rate, and the next caller waits for its full turn."""
        bucket = TokenBucket(1 * MB, 200_000)
        t0 = time.monotonic()
        bucket.consume(600_000)
        self.assertAlmostEqual(time.monotonic() - t0, 0.4, delta=0.05)
        bucket.consume(600_000)
        self.assertAlmostEqual(time.monotonic() - t0, 1.0, delta=0.06)

    def test_idle_time_is_not_saved_up(self):
        """G9.4: after a pause, only one burst goes out at once, not everything the pause could have carried."""
        bucket = TokenBucket(1 * MB, 100_000)
        bucket._updated -= 60                       # as if nothing was sent for a minute
        t0 = time.monotonic()
        bucket.consume(100_000)
        self.assertLess(time.monotonic() - t0, 0.05)
        bucket.consume(300_000)
        self.assertAlmostEqual(time.monotonic() - t0, 0.3, delta=0.05)

    def test_unlimited(self):
        """G9.5: without a limit, 10,000 calls of consume(1 MB) take less than 0.1 s."""
        bucket = TokenBucket(None, 1)
        t0 = time.monotonic()
        for _ in range(10_000):
            bucket.consume(MB)
        self.assertLess(time.monotonic() - t0, 0.1)

    def test_invalid_values(self):
        """G9.6: impossible rates, bursts, sizes and texts raise ValueError; the agreed formats work."""
        for bad in (0, -1, -0.5, float("nan"), float("inf")):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    TokenBucket(bad, 1000)
                with self.assertRaises(ValueError):
                    TokenBucket(1000, bad)
        with self.assertRaises(ValueError):
            TokenBucket(1000, 1000).consume(-1)
        for text in ("", "abc", "-5MB", "5XB", "MB", "0MB", "0.0KB", "5", "5Mb", "5mb", "5 MB", " 5MB", "5MB\n", "+5MB",
                     "1e3MB", "infMB", "nanMB", ".5MB", "5.MB", "1,5MB", "5MBMB", "5GB", "٥MB", "9" * 400 + "MB"):
            with self.subTest(text=text[:10]), self.assertRaises(ValueError):
                parse_rate(text)
        for text, rate in (("500KB", 500_000), ("5MB", 5 * MB), ("1.5MB", 1.5 * MB), ("0.5MB", 0.5 * MB)):
            self.assertEqual(parse_rate(text), rate)


class TestLimitedNodes(DownloadTestCase):

    def limited(self, n, limits, settings):
        cluster = local_cluster(n, self.tmp / "nodes", settings=settings, upload_limits=limits)
        nodes = cluster.__enter__()
        self.addCleanup(cluster.__exit__, None, None, None)
        return nodes

    def test_one_source_for_three(self):
        """G9.7: a source limited to 2 MB/s that serves 3 downloaders at once sends 2 MB/s in total, not each."""
        source, *others = self.limited(4, {0: 2 * MB}, dataclasses.replace(FAST, CHUNK_SIZE=100_000))
        path = make_random_file(self.tmp / "f", 3 * MB, seed=97)
        for node in others:
            file_id = self.share_from([source], node, path)
        t0 = time.monotonic()
        transfers = [(node, node.download(file_id)) for node in others]
        ends = [self.result(node, transfer_id) for node, transfer_id in transfers]
        took = time.monotonic() - t0
        for event in ends:
            self.assertEqual((event.kind, event.data.get("failures")), (TRANSFER_DONE, {}), event.data)
            self.assertEqual(sha256_file(event.data["path"]), sha256_file(path))
            self.assertEqual(event.data["per_peer"], {source.node_id: 30})
        self.assertLessEqual(9 * MB / took, 2.2 * MB)
        self.assertGreaterEqual(9 * MB / took, 1.8 * MB)

    def test_limits_add_up(self):
        """G9.8: 30 MB from 3 sources limited to 2 MB/s each arrives at 5 to 6.6 MB/s."""
        nodes = self.limited(4, dict.fromkeys(range(3), 2 * MB), dataclasses.replace(FAST, CHUNK_TIMEOUT_S=10))
        path = make_random_file(self.tmp / "f", 30 * MB, seed=98)
        event = self.result(nodes[3], nodes[3].download(self.share_from(nodes[:3], nodes[3], path)))
        self.assertEqual((event.kind, event.data.get("failures")), (TRANSFER_DONE, {}), event.data)
        self.assertEqual(sha256_file(event.data["path"]), sha256_file(path))
        self.assertTrue(5 <= event.data["throughput_MBps"] <= 6.6, event.data["throughput_MBps"])
        self.assertTrue(all(9 <= n <= 10 for n in event.data["per_peer"].values()), event.data["per_peer"])

    def test_stop_while_waiting(self):
        """G9.7: stop() doesn't wait for the limiter, and a limit too low to be useful gives a warning."""
        with self.assertLogs("peersync.chunk_server", "WARNING") as logs:
            source, d = self.limited(2, {0: 100}, dataclasses.replace(SMALL, CHUNK_TIMEOUT_S=8))
        self.assertIn("upload limit is too low", logs.output[0])
        d.download(self.share_from([source], d, make_random_file(self.tmp / "f", 5000, seed=99)))
        wait_until(lambda: source._features["chunk_server"]._bucket._tokens < 0, 3, "the source to wait")
        t0 = time.monotonic()
        source.stop()
        self.assertLess(time.monotonic() - t0, 0.5)


if __name__ == "__main__":
    unittest.main()
