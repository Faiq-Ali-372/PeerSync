"""Gate G7: parallel download from several sources (DEVELOPMENT_PLAN.md §3, §10 P7)."""

import dataclasses
import threading
import time
import tracemalloc
import unittest
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from peersync.connection import close_socket
from peersync.downloader import set_size
from peersync.events import (MESSAGE_ACKED, TRANSFER_DONE, TRANSFER_FAILED, TRANSFER_PEER_FAILED, TRANSFER_PROGRESS,
                             TRANSFER_STARTED)
from peersync.protocol import CHUNK_REQUEST, MANIFEST_REQUEST
from peersync.test_hooks import TestHooks
from tests.helpers import (FAST, SMALL, DownloadTestCase, FakeSource, count_open_sockets, is_mesh, local_cluster,
                           make_random_file, no_threads, precise_sleep, sha256_file, slow, wait_until)


class ParallelTestCase(DownloadTestCase):

    def timed_download(self, delays, chunks, seed):
        """Download `chunks` chunks from one source per delay. Returns the sources and the last event."""
        n = len(delays)
        hooks = {i: TestHooks(delay_per_chunk_s=delay) for i, delay in enumerate(delays)}
        with precise_sleep(), local_cluster(n + 1, self.tmp / f"{n}-sources", settings=SMALL, hooks=hooks) as nodes:
            path = make_random_file(self.tmp / "f", chunks * SMALL.CHUNK_SIZE, seed=seed)
            file_id = self.share_from(nodes[:n], nodes[n], path)
            event = self.result(nodes[n], nodes[n].download(file_id))
            self.assertEqual(event.kind, TRANSFER_DONE, event.data)
            self.assertEqual(sha256_file(event.data["path"]), sha256_file(path))
            return [node.node_id for node in nodes[:n]], event.data


class TestParallel(ParallelTestCase):

    def test_three_sources(self):
        """G7.1: 50 MB from 3 sources is identical, each chunk is served exactly once, every source helps."""
        nodes = self.cluster(4, settings=FAST)
        d, sources = nodes[3], nodes[:3]
        path = make_random_file(self.tmp / "f", 50_000_000, seed=71)
        served = self.count_served(sources)
        file_id = self.share_from(sources, d, path)
        events = self.all_events(d, d.download(file_id))
        chunks = -(-50_000_000 // FAST.CHUNK_SIZE)
        self.assertEqual((events[0].kind, events[-1].kind), (TRANSFER_STARTED, TRANSFER_DONE), events[-1].data)
        self.assertEqual(events[0].data["sources"], sorted(s.node_id for s in sources))
        self.assertEqual(sha256_file(events[-1].data["path"]), sha256_file(path))
        self.assertEqual(sorted(index for _, index in served), list(range(chunks)))
        by_source = Counter(node_id for node_id, _ in served)
        self.assertEqual(set(by_source), {s.node_id for s in sources}, "a source served nothing")
        self.assertEqual(events[-1].data["per_peer"], dict(by_source))
        self.assertNotIn(TRANSFER_PEER_FAILED, [e.kind for e in events])

    def test_speedup(self):
        """G7.2: with 50 ms per chunk, 60 chunks take about 3.0 s from 1 source, at most 1.25 s from 3."""
        _, one = self.timed_download([0.05], 60, seed=72)
        _, three = self.timed_download([0.05] * 3, 60, seed=72)
        self.assertAlmostEqual(one["duration_s"], 3.0, delta=0.4)
        self.assertLessEqual(three["duration_s"], 1.25)
        self.assertGreaterEqual(one["duration_s"] / three["duration_s"], 2.4)

    def test_workers_never_wait_for_each_other(self):
        """G7.2: while one source is silent, the other two deliver every other chunk.

        With two requests in flight, test_speedup can't notice a lock held while waiting for a chunk:
        the other sources get their next chunks ready in the meantime. A silent source shows it.
        """
        hooks = {0: TestHooks(freeze_after_n_chunks=0)}
        nodes = self.cluster(4, settings=dataclasses.replace(SMALL, CHUNK_TIMEOUT_S=8), hooks=hooks)
        d, chunks = nodes[3], 60
        path = make_random_file(self.tmp / "f", chunks * SMALL.CHUNK_SIZE, seed=722)
        file_id = self.share_from(nodes[:3], d, path)
        d.download(file_id)
        rest = chunks - SMALL.REQUESTS_IN_FLIGHT
        try:
            wait_until(lambda: d.transfers()[0].done_chunks >= rest, 3, f"{rest} chunks without the silent source")
            self.assertEqual(d.transfers()[0].done_chunks, rest)
        finally:
            hooks[0].unfreeze.set()
        event = self.result(d, d.transfers()[0].transfer_id)
        self.assertEqual(event.kind, TRANSFER_DONE, event.data)
        self.assertEqual(sha256_file(event.data["path"]), sha256_file(path))

    def test_load_balancing(self):
        """G7.3: sources needing 10, 20 and 40 ms per chunk serve 57%, 29% and 14% (±10 points)."""
        sources, result = self.timed_download([0.01, 0.02, 0.04], 120, seed=73)
        shares = [100 * result["per_peer"].get(s, 0) / 120 for s in sources]
        self.assertAlmostEqual(sum(shares), 100)
        for share, ideal in zip(shares, (57, 29, 14)):
            self.assertAlmostEqual(share, ideal, delta=10, msg=f"shares: {shares}")

    @slow
    def test_two_downloads_and_chat(self):
        """G7.4: 2 files from the same 3 sources at once are correct, and chat RTT p95 stays under 250 ms."""
        nodes = self.cluster(4, settings=FAST)
        d, sources = nodes[3], nodes[:3]
        paths = [make_random_file(self.tmp / f"f{i}", 80_000_000 + i, seed=740 + i) for i in range(2)]
        ids = [self.share_from(sources, d, path) for path in paths]
        transfer_ids = [d.download(file_id) for file_id in ids]
        sent, events = [], []
        while any(t.state == "running" for t in d.transfers()):
            sent.append(d.send_broadcast("hello"))
            time.sleep(0.01)                    # the pace of the chat

        def all_acked():
            while not d.events.empty():
                events.append(d.events.get_nowait())
            return sum(e.kind == MESSAGE_ACKED for e in events) == 3 * len(sent)

        wait_until(all_acked, 5, "an ACK from every peer for every message")
        ends = {e.data["transfer_id"]: e for e in events if e.kind in (TRANSFER_DONE, TRANSFER_FAILED)}
        self.assertEqual(set(ends), set(transfer_ids))
        for transfer_id, path in zip(transfer_ids, paths):
            self.assertEqual(ends[transfer_id].kind, TRANSFER_DONE, ends[transfer_id].data)
            self.assertEqual(sha256_file(ends[transfer_id].data["path"]), sha256_file(path))
        rtts = sorted(e.data["rtt_ms"] for e in events if e.kind == MESSAGE_ACKED)
        self.assertGreaterEqual(len(sent), 20, "the downloads ended too early to measure anything")
        self.assertLess(rtts[int(len(rtts) * 0.95)], 250)


class TestEdges(ParallelTestCase):

    def test_same_download_twice(self):
        """G7.5: 10 threads request the same file at once: one transfer_id, one download."""
        nodes = self.cluster(3, hooks={i: TestHooks(delay_per_chunk_s=0.01) for i in range(2)})
        d, sources = nodes[2], nodes[:2]
        served = self.count_served(sources)
        file_id = self.share_from(sources, d, make_random_file(self.tmp / "f", 30_000, seed=75))
        start = threading.Barrier(10)

        def download(_):
            start.wait(5)
            return d.download(file_id)

        with ThreadPoolExecutor(10) as pool:
            (transfer_id,) = set(pool.map(download, range(10), timeout=10))
        self.assertEqual(self.result(d, transfer_id).kind, TRANSFER_DONE)
        self.assertEqual((len(d.transfers()), len(served), self.downloads(d)), (1, 30, ["f"]))
        again = d.download(file_id)
        self.assertNotEqual(again, transfer_id, "a finished download must not be returned")
        self.assertEqual(self.result(d, again).kind, TRANSFER_DONE)

    def test_more_sources_than_chunks(self):
        """G7.6: a file of 2 chunks, or none, from 4 sources completes, and every worker ends."""
        nodes = self.cluster(5)
        d, sources = nodes[4], nodes[:4]
        for size, chunks in ((1500, 2), (0, 0)):
            with self.subTest(chunks=chunks):
                path = make_random_file(self.tmp / f"f{size}", size, seed=76)
                file_id = self.share_from(sources, d, path)
                event = self.result(d, d.download(file_id))
                self.assertEqual(event.kind, TRANSFER_DONE, event.data)
                self.assertEqual(sum(event.data["per_peer"].values()), chunks)
                self.assertEqual(Path(event.data["path"]).read_bytes(), path.read_bytes())
                self.assertEqual([t.name for t in threading.enumerate() if t.name.startswith("worker-")], [])

    def refuse_worker(self, downloader, source):
        """From now on, the downloader can't start a worker thread for this source."""
        real_spawn = downloader.spawn

        def spawn(target, name, *args):
            if name.startswith("worker-") and args[0] == source.node_id:
                raise RuntimeError("can't start new thread")
            return real_spawn(target, name, *args)

        downloader.spawn = spawn

    def test_worker_cannot_start(self):
        """G7.6: if there is no thread for one of 3 workers, the other two fetch the whole file."""
        nodes = self.cluster(4)
        path = make_random_file(self.tmp / "f", 50 * SMALL.CHUNK_SIZE, seed=761)
        file_id = self.share_from(nodes[:3], nodes[3], path)
        with no_threads("worker-"):
            event = self.result(nodes[3], nodes[3].download(file_id))
        self.assertEqual(event.kind, TRANSFER_FAILED, "no worker at all")
        self.assertEqual(list((nodes[3].data_dir / "downloads").iterdir()), [])
        self.refuse_worker(nodes[3], nodes[1])
        event = self.result(nodes[3], nodes[3].download(file_id))
        self.assertEqual(event.kind, TRANSFER_DONE, event.data)
        self.assertEqual(sha256_file(event.data["path"]), sha256_file(path))
        self.assertNotIn(nodes[1].node_id, event.data["per_peer"])

    def test_missing_worker_is_not_waited_for(self):
        """G7.6: a bad chunk doesn't wait for a source whose worker never started; the download ends."""
        nodes = self.cluster(3, hooks={0: TestHooks(corrupt_chunk_indices=frozenset(range(10)))})
        refused, d = nodes[1:]
        file_id = self.share_from(nodes[:2], d, make_random_file(self.tmp / "f", 2 * SMALL.CHUNK_SIZE, seed=762))
        self.refuse_worker(d, refused)
        event = self.result(d, d.download(file_id))
        self.assertEqual(event.kind, TRANSFER_FAILED, event.data)
        self.assertIn("SHA-256", event.data["reason"])
        self.assertEqual(self.downloads(d), [])

    def test_download_cannot_start(self):
        """G7.5: if there is no thread for a download, the caller is told, and the next try works."""
        a, d = self.cluster(2)
        path = make_random_file(self.tmp / "f", 5 * SMALL.CHUNK_SIZE, seed=751)
        file_id = self.share_from([a], d, path)
        with no_threads("download-"), self.assertRaises(RuntimeError):
            d.download(file_id)
        self.assertEqual(d.transfers(), [])
        event = self.result(d, d.download(file_id))
        self.assertEqual(event.kind, TRANSFER_DONE, event.data)

    def test_no_sources(self):
        """G7.7: a file nobody has fails with "no sources" within WHO_HAS_WAIT_S + 1 s."""
        for node in (self.cluster(3)[0], self.node("alone")):
            with self.subTest(peers=len(node.peers())):
                t0 = time.monotonic()
                event = self.result(node, node.download("a" * 64))
                self.assertLess(time.monotonic() - t0, SMALL.WHO_HAS_WAIT_S + 1)
                self.assertEqual((event.kind, event.data["reason"]), (TRANSFER_FAILED, "no sources"))

    def test_waiting_for_answers(self):
        """G7.7: the search ends as soon as every peer has answered, and at once when the node stops."""
        settings = dataclasses.replace(SMALL, WHO_HAS_WAIT_S=10)
        nodes = self.cluster(3, settings=settings)
        file_id = self.share_from(nodes[:2], nodes[2], make_random_file(self.tmp / "f", 5000, seed=77))
        t0 = time.monotonic()
        event = self.result(nodes[2], nodes[2].download(file_id))
        self.assertEqual((event.kind, len(event.data["per_peer"]) >= 1), (TRANSFER_DONE, True))
        self.assertLess(time.monotonic() - t0, 2, "it waited although everyone had answered")
        transfer_id = nodes[2].download("a" * 64)       # nobody answers this one
        wait_until(lambda: nodes[2]._features["files"]._searches, 2, "searching")
        t0 = time.monotonic()
        nodes[2].stop()
        self.assertLess(time.monotonic() - t0, 1)
        self.assertEqual(self.result(nodes[2], transfer_id).kind, TRANSFER_FAILED)

    def test_outdated_announcement(self):
        """G7.7: a peer that announced the file but doesn't answer WHO_HAS isn't used as a source."""
        d = self.node()
        honest = FakeSource(self, d, bytes(5000), node_id="a" * 32)
        silent = FakeSource(self, d, bytes(5000), node_id="b" * 32)
        silent.has.clear()
        events = self.all_events(d, d.download(honest.manifest.file_id))
        self.assertEqual((events[0].data["sources"], events[-1].kind), (["a" * 32], TRANSFER_DONE))
        self.assertEqual(silent.requests, [])

    def test_deleted_source_file(self):
        """G7.7: a holder that has deleted or edited its file isn't used; without another one: "no sources"."""
        for name, change in (("deleted", lambda p: p.unlink()), ("edited", lambda p: p.write_bytes(b"new"))):
            with self.subTest(name), local_cluster(3, self.tmp / name, settings=SMALL) as (a, b, d):
                paths = [make_random_file(self.tmp / f"{name}-{i}", 20_000, seed=770) for i in "ab"]
                self.assertEqual(a.share_file(paths[0]), file_id := b.share_file(paths[1]))
                wait_until(lambda: any(f.holders == {a.node_id, b.node_id} for f in d.remote_files()), 2, "announced")
                change(paths[0])
                events = self.all_events(d, d.download(file_id))
                self.assertEqual((events[0].kind, events[0].data.get("sources")), (TRANSFER_STARTED, [b.node_id]))
                self.assertEqual((events[-1].kind, events[-1].data["failures"]), (TRANSFER_DONE, {}))
                change(paths[1])
                Path(events[-1].data["path"]).unlink()
                events = self.all_events(d, d.download(file_id))
                self.assertEqual([(e.kind, e.data.get("reason")) for e in events], [(TRANSFER_FAILED, "no sources")])

    def test_auto_serve(self):
        """G7.8: after D downloads a file, D is one of the sources when a new node E downloads it."""
        hooks = {i: TestHooks(delay_per_chunk_s=0.005) for i in range(3)}
        nodes = self.cluster(3, hooks=hooks)
        d, sources = nodes[2], nodes[:2]
        path = make_random_file(self.tmp / "f", 60_000, seed=78)
        file_id = self.share_from(sources, d, path)
        saved = Path(self.result(d, d.download(file_id)).data["path"])
        (shared,) = d.shared_files()
        self.assertEqual((shared.manifest.file_id, shared.path, shared.manifest.name), (file_id, saved.resolve(), "f"))
        wait_until(lambda: any(d.node_id in f.holders for f in sources[0].remote_files()), 2, "D announces it")
        e = self.node("E")
        e.connect("127.0.0.1", nodes[0].port)
        wait_until(lambda: is_mesh([*nodes, e]), 3, "E joins")
        event = self.result(e, e.download(file_id))
        self.assertEqual(set(event.data["per_peer"]), {n.node_id for n in nodes}, "D must serve at least one chunk")
        self.assertEqual(sha256_file(event.data["path"]), sha256_file(path))

    def test_progress(self):
        """G7.9: progress never goes back, ends at the total, and stays at or below 6 events per second."""
        nodes = self.cluster(4, hooks={i: TestHooks(delay_per_chunk_s=0.03) for i in range(3)})
        d, chunks = nodes[3], 200
        path = make_random_file(self.tmp / "f", chunks * 1000 - 1, seed=79)
        file_id = self.share_from(nodes[:3], d, path)
        events = self.all_events(d, d.download(file_id))
        self.assertEqual([e.kind for e in events],
                         [TRANSFER_STARTED, *[TRANSFER_PROGRESS] * (len(events) - 2), TRANSFER_DONE])
        progress = events[1:-1]
        self.assertGreaterEqual(len(progress), 5, "2 s of downloading should give about 10 events")
        for key in ("done_chunks", "bytes_done"):
            values = [e.data[key] for e in progress]
            self.assertEqual(values, sorted(values), f"{key} went backwards")
        for e in progress:
            self.assertEqual((e.data["total_chunks"], sum(e.data["per_peer"].values())),
                             (chunks, e.data["done_chunks"]))
        self.assertEqual((progress[-1].data["done_chunks"], progress[-1].data["bytes_done"]), (chunks, chunks * 1000 - 1))
        for first in progress:
            in_one_second = [e for e in progress if first.ts <= e.ts < first.ts + 1]
            self.assertLessEqual(len(in_one_second), SMALL.PROGRESS_EVENT_HZ + 1)

    def test_unreachable_source(self):
        """G7.12: a peer that can call us, but whose firewall blocks our calls, is dropped with a clear reason."""
        data = make_random_file(self.tmp / "f", 20_000, seed=713).read_bytes()
        for name, blocked, others in (("asked first", "0", "12"), ("asked later", "2", "01"), ("alone", "0", "")):
            with self.subTest(name):
                d = self.node(name, dataclasses.replace(SMALL, CONNECT_TIMEOUT_S=0.5))
                sources = {c: FakeSource(self, d, data, node_id=c * 32) for c in blocked + others}
                close_socket(sources[blocked].server)       # no new connections; the control connection stays
                events = self.all_events(d, d.download(sources[blocked].manifest.file_id))
                port = next(p.port for p in d.peers() if p.node_id == blocked * 32)
                reason = rf"can't connect to 127\.0\.0\.1:{port} \(.+\)\. Does the firewall there allow Python\?"
                failed = [(e.data["node_id"], e.data["reason"]) for e in events if e.kind == TRANSFER_PEER_FAILED]
                self.assertEqual([node_id for node_id, _ in failed], [blocked * 32])
                self.assertRegex(failed[0][1], f"^{reason}$")
                if others:
                    self.assertEqual(events[-1].kind, TRANSFER_DONE, events[-1].data)
                    self.assertEqual(Path(events[-1].data["path"]).read_bytes(), data)
                else:
                    self.assertEqual(events[-1].kind, TRANSFER_FAILED)
                    self.assertRegex(events[-1].data["reason"], f"^nobody who has this file could send it: {reason}$")
                    self.assertEqual(self.downloads(d), [])
                d.stop()

    def test_wrong_manifest_from_one_source(self):
        """G7.12: the source asked first sends a wrong chunk list: only that source is dropped."""
        d = self.node()
        data = make_random_file(self.tmp / "f", 20_000, seed=712).read_bytes()
        liar, *honest = [FakeSource(self, d, data, node_id=c * 32) for c in "012"]
        liar.answer = lambda msg: (liar.manifest_msg(chunk_hashes=["a" * 64] * 20), b"")
        events = self.all_events(d, d.download(liar.manifest.file_id))
        self.assertEqual(events[-1].kind, TRANSFER_DONE, events[-1].data)
        self.assertEqual(Path(events[-1].data["path"]).read_bytes(), data)
        failed = [(e.data["node_id"], e.data["reason"]) for e in events if e.kind == TRANSFER_PEER_FAILED]
        self.assertEqual([node_id for node_id, _ in failed], ["0" * 32])
        self.assertIn("wrong chunk list", failed[0][1])
        started = next(e for e in events if e.kind == TRANSFER_STARTED)
        self.assertEqual(started.data["sources"], ["1" * 32, "2" * 32])
        self.assertEqual([r["type"] for r in liar.requests], [MANIFEST_REQUEST])
        asked = [r["index"] for s in honest for r in s.requests if r["type"] == CHUNK_REQUEST]
        self.assertEqual(sorted(asked), list(range(20)))


class TestResources(ParallelTestCase):

    @slow
    def test_bounded_memory(self):
        """G7.10: downloading 500 MB from 3 sources keeps peak Python memory under 50 MB."""
        nodes = self.cluster(4, settings=FAST)
        size = 500 * 1024 * 1024
        with open(self.tmp / "big", "wb") as f:
            set_size(f, size)
        file_id = self.share_from(nodes[:3], nodes[3], self.tmp / "big")
        tracemalloc.start()
        try:
            event = self.result(nodes[3], nodes[3].download(file_id), timeout=60)
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        self.assertEqual((event.kind, sum(event.data.get("per_peer", {}).values())), (TRANSFER_DONE, 500), event.data)
        self.assertLess(peak, 50 * 1024 * 1024)

    @slow
    def test_many_downloads(self):
        """G7.11: after 20 downloads from 3 sources, threads and sockets are back at their starting values."""
        nodes = self.cluster(4)
        file_id = self.share_from(nodes[:3], nodes[3], make_random_file(self.tmp / "f", 60_000, seed=711))

        def used():
            return threading.active_count(), [count_open_sockets(node) for node in nodes]

        wait_until(lambda: not any(t.name.startswith(("handshake", "share")) for t in threading.enumerate()), 3, "quiet")
        start = used()
        for _ in range(20):
            self.assertEqual(self.result(nodes[3], nodes[3].download(file_id)).kind, TRANSFER_DONE)
        wait_until(lambda: used() == start, 3, "threads and sockets back at the start")


if __name__ == "__main__":
    unittest.main()
