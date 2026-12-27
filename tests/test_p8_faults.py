"""Gate G8: a download survives sources that die, freeze or send bad data (DEVELOPMENT_PLAN.md §10 P8)."""

import contextlib
import dataclasses
import random
import socket
import threading
import time
import unittest
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest import mock

from peersync.downloader import ChunkQueue, Download, SourceError
from peersync.events import TRANSFER_DONE, TRANSFER_FAILED, TRANSFER_PEER_FAILED, TRANSFER_WAITING
from peersync.protocol import CHUNK_REQUEST, MANIFEST_REQUEST, ConnectionClosed, encode_frame
from peersync.test_hooks import TestHooks
from tests.helpers import SMALL, DownloadTestCase, FakeSource, local_cluster, make_random_file, sha256_file, wait_until

A, B, C = "a" * 32, "b" * 32, "c" * 32

# For G8.5. With each of these seeds, 3 of the first 20 chunks are bad and then none until the 50th.
# So the test always sees the same number of failures, and no chunk fails 4 times by bad luck.
SEEDS = (200, 548, 630)


class FaultTestCase(DownloadTestCase):

    def setUp(self):
        super().setUp()
        self.killers = []
        self.addCleanup(lambda: [t.join(10) for t in self.killers])

    def kill_at(self, sources, served, plan):
        """plan maps a victim to a number of served chunks. From then on, its next chunk is its last.

        The victim stops while it holds a chunk. The other sources wait for that, so the test
        doesn't depend on who happens to be faster.
        """
        dead = {victim: threading.Event() for victim in plan}

        def patch(node):
            server = node._features["chunk_server"]
            real = server._chunk

            def chunk(msg):
                reply = real(msg)                       # also adds it to `served`
                if node in plan and len(served) >= plan[node] and not dead[node].is_set():
                    killer = threading.Thread(target=node.stop, name="killer")
                    self.killers.append(killer)
                    killer.start()
                    wait_until(lambda: all(s.fileno() == -1 for s in list(node._raw_socks)), 5, "victim dead")
                    dead[node].set()
                for victim, at in plan.items():
                    if victim is not node and len(served) >= at:
                        dead[victim].wait(5)
                return reply

            server._chunk = chunk

        for node in sources:
            patch(node)

    def hold_back(self, nodes, until):
        """These nodes answer chunk requests only once until(node) is true.

        So a fault surely happens before the healthy sources have finished everything.
        """
        for node in nodes:
            server = node._features["chunk_server"]

            def chunk(msg, node=node, real=server._chunk):
                wait_until(lambda: until(node), 5, "the fault to happen first")
                return real(msg)

            server._chunk = chunk

    def stay_frozen(self, sources, hooks):
        """Once a source has frozen, it stays silent on every new connection too."""
        for i, source in enumerate(sources):
            server, served = source._features["chunk_server"], []

            def chunk(msg, real=server._chunk, hook=hooks[i], limit=hooks[i].freeze_after_n_chunks, served=served):
                served.append(msg["index"])
                if len(served) >= limit:
                    hook.freeze_after_n_chunks = 0
                return real(msg)

            server._chunk = chunk

    def cut_off(self, node):
        """What happens when the Wi-Fi of this computer goes off: every connection breaks at the same time."""
        with node.peers_lock:
            socks = [*node._raw_socks, *(c.sock for c in node._open)]
        for sock in socks:
            with contextlib.suppress(OSError):
                sock.shutdown(socket.SHUT_RDWR)

    def until_waiting(self, node, transfer_id) -> list:
        """The events of this download up to and including transfer_waiting."""
        events = []

        def waiting():
            while not node.events.empty():
                event = node.events.get_nowait()
                if event.data.get("transfer_id") == transfer_id:
                    events.append(event)
                    if event.kind in (TRANSFER_DONE, TRANSFER_FAILED, TRANSFER_WAITING):
                        return True

        wait_until(waiting, 10, "the download to wait")
        self.assertEqual(events[-1].kind, TRANSFER_WAITING, events[-1].data)
        return events

    def peer_failures(self, events) -> list[str]:
        return [e.data["node_id"] for e in events if e.kind == TRANSFER_PEER_FAILED]

    def assertCorrect(self, event, path):
        self.assertEqual(event.kind, TRANSFER_DONE, event.data)
        self.assertEqual(sha256_file(event.data["path"]), sha256_file(path))

    def spy_on_writes(self) -> list[int]:
        """The offset of every chunk written to any file."""
        offsets, real = [], Download._write

        def write(f, offset, data):
            offsets.append(offset)
            real(f, offset, data)

        patcher = mock.patch.object(Download, "_write", staticmethod(write))
        patcher.start()
        self.addCleanup(patcher.stop)
        return offsets


class TestDeadSources(FaultTestCase):

    def test_source_killed(self):
        """G8.1: 1 of 3 sources is killed at 30%, 50% or 90%: the file is correct, its chunk is fetched again."""
        path = make_random_file(self.tmp / "f", 100_000, seed=81)
        for percent in (30, 50, 90):
            with self.subTest(percent), local_cluster(4, self.tmp / str(percent), settings=SMALL) as nodes:
                d, sources, victim = nodes[3], nodes[:3], nodes[1]
                served = self.count_served(sources)
                self.kill_at(sources, served, {victim: percent})
                file_id = self.share_from(sources, d, path)
                events = self.all_events(d, d.download(file_id))
                self.assertCorrect(events[-1], path)
                asked = Counter(index for _, index in served)
                (held,) = [index for index, times in asked.items() if times > 1]
                self.assertEqual((len(asked), asked[held]), (100, 2))
                first, second = [node_id for node_id, index in served if index == held]
                self.assertEqual(first, victim.node_id)
                self.assertNotEqual(second, victim.node_id)
                self.assertEqual(self.peer_failures(events), [victim.node_id])
                self.assertEqual(events[-1].data["failures"], {victim.node_id: 1})
                self.assertEqual(sum(events[-1].data["per_peer"].values()), 100)

    def test_killed_inside_a_chunk(self):
        """G8.1: a source that dies in the middle of sending a chunk: nothing of that half is written."""
        d = self.node()
        data = make_random_file(self.tmp / "f", 20_000, seed=811).read_bytes()
        dying, honest = FakeSource(self, d, data, node_id=A), FakeSource(self, d, data, node_id=B)

        asked = threading.Event()

        def wait_first(msg):
            if msg["type"] == CHUNK_REQUEST:
                asked.wait(5)
            return honest.honest(msg)

        def half(msg):
            if msg["type"] != CHUNK_REQUEST:
                return dying.honest(msg)
            frame = encode_frame(*dying.honest(msg))
            dying.socks[-1].sendall(frame[:len(frame) - 500])
            asked.set()
            raise ConnectionClosed("died")

        dying.answer, honest.answer = half, wait_first
        written = self.spy_on_writes()
        events = self.all_events(d, d.download(honest.manifest.file_id))
        self.assertCorrect(events[-1], self.tmp / "f")
        self.assertEqual(sorted(written), list(range(0, 20_000, 1000)))
        self.assertEqual((events[-1].data["per_peer"], events[-1].data["failures"]), ({B: 20}, {A: 1}))

    def test_requests_in_flight(self):
        """G8.1: a source gets REQUESTS_IN_FLIGHT requests ahead, never more, and all come back if it dies."""
        data = make_random_file(self.tmp / "f", 20_000, seed=812).read_bytes()
        for limit in (1, 2, 5):
            with self.subTest(limit):
                d = self.node(f"n{limit}", dataclasses.replace(SMALL, REQUESTS_IN_FLIGHT=limit))
                silent, honest = FakeSource(self, d, data, node_id=A), FakeSource(self, d, data, node_id=B)

                def asked(source):
                    return [r["index"] for r in source.requests if r["type"] == CHUNK_REQUEST]

                def answer(msg):
                    if msg["type"] == CHUNK_REQUEST:
                        wait_until(lambda: len(asked(silent)) >= limit, 5, "all requests to the silent source")
                    return honest.honest(msg)

                silent.answer = lambda msg: silent.honest(msg) if msg["type"] != CHUNK_REQUEST else None
                honest.answer = answer
                events = self.all_events(d, d.download(honest.manifest.file_id))
                self.assertCorrect(events[-1], self.tmp / "f")
                self.assertEqual(len(set(asked(silent))), limit)
                self.assertEqual(len(asked(silent)), limit)
                self.assertEqual(sorted(asked(honest)), list(range(20)))
                self.assertEqual(events[-1].data["failures"], {A: 1})
                silent.close()
                honest.close()

    def test_die_one_by_one(self):
        """G8.2: of 3 sources, one dies at 30% and one at 60%. The last one finishes the file."""
        nodes = self.cluster(4)
        d, sources = nodes[3], nodes[:3]
        served = self.count_served(sources)
        self.kill_at(sources, served, {nodes[0]: 30, nodes[1]: 60})
        path = make_random_file(self.tmp / "f", 100_000, seed=82)
        events = self.all_events(d, d.download(self.share_from(sources, d, path)))
        self.assertCorrect(events[-1], path)
        dead = [nodes[0].node_id, nodes[1].node_id]
        self.assertEqual(self.peer_failures(events), dead)
        self.assertEqual(events[-1].data["failures"], dict.fromkeys(dead, 1))
        self.assertEqual((len(served), len({index for _, index in served})), (102, 100))

    def test_connections_dropped(self):
        """G8.2: two sources drop the connection after exactly 5 chunks each. The third does the rest."""
        nodes = self.cluster(4, hooks={0: TestHooks(drop_connection_after_n_chunks=5),
                                       1: TestHooks(drop_connection_after_n_chunks=5)})
        d, ids = nodes[3], [n.node_id for n in nodes[:3]]
        served = self.count_served(nodes[:3])
        self.hold_back([nodes[2]], lambda _: sum(i != ids[2] for i, _ in served) == 10)
        path = make_random_file(self.tmp / "f", 60_000, seed=821)
        events = self.all_events(d, d.download(self.share_from(nodes[:3], d, path)))
        self.assertCorrect(events[-1], path)
        self.assertEqual(events[-1].data["per_peer"], {ids[0]: 5, ids[1]: 5, ids[2]: 50})
        self.assertEqual(sorted(self.peer_failures(events)), sorted(ids[:2]))

    def test_all_die(self):
        """G8.3: when all sources die, or all freeze, the download fails in time and leaves nothing behind."""
        path = make_random_file(self.tmp / "f", 60_000, seed=83)
        for name, hooks in (("die", {}), ("freeze", {i: TestHooks(freeze_after_n_chunks=4) for i in range(3)})):
            with self.subTest(name), local_cluster(4, self.tmp / name, settings=SMALL, hooks=hooks) as nodes:
                d, sources = nodes[3], nodes[:3]
                if name == "die":
                    self.kill_at(sources, self.count_served(sources), {s: 10 * (i + 1) for i, s in enumerate(sources)})
                else:
                    self.stay_frozen(sources, hooks)
                file_id = self.share_from(sources, d, path)
                t0 = time.monotonic()
                events = self.all_events(d, d.download(file_id))
                self.assertLess(time.monotonic() - t0, SMALL.CHUNK_TIMEOUT_S + 2)
                self.assertEqual(events[-1].kind, TRANSFER_FAILED)
                self.assertRegex(events[-1].data["reason"], "^nobody who has this file came back within 0.3 seconds")
                self.assertEqual([e.kind for e in events].count(TRANSFER_WAITING), 1)
                self.assertEqual(sorted(self.peer_failures(events)), sorted(s.node_id for s in sources))
                self.assertEqual(self.downloads(d), [])
                self.assertEqual([t.name for t in threading.enumerate() if t.name.startswith("worker-")], [])

    def test_stop_while_downloading(self):
        """G8.3: stopping the downloader ends every worker at once, and no source is blamed for it."""
        nodes = self.cluster(4, hooks={0: TestHooks(freeze_after_n_chunks=2), 1: TestHooks(freeze_after_n_chunks=2),
                                       2: TestHooks(delay_per_chunk_s=0.01)})
        d = nodes[3]
        served = self.count_served(nodes[:3])
        file_id = self.share_from(nodes[:3], d, make_random_file(self.tmp / "f", 500_000, seed=831))
        transfer_id = d.download(file_id)
        wait_until(lambda: len(served) > 10, 3, "downloading")
        t0 = time.monotonic()
        d.stop()
        self.assertLess(time.monotonic() - t0, 0.8)
        events = self.all_events(d, transfer_id)
        self.assertEqual((events[-1].kind, events[-1].data["reason"]), (TRANSFER_FAILED, "the node is stopping"))
        self.assertEqual((self.peer_failures(events), self.downloads(d)), ([], []))

    def test_disk_error(self):
        """G8.3: if our own disk fails, the download ends at once and no source is blamed."""
        nodes = self.cluster(3)
        file_id = self.share_from(nodes[:2], nodes[2], make_random_file(self.tmp / "f", 50_000, seed=832))
        real_open, calls = open, []

        def broken(file, mode="r", *args, **kwargs):
            f = real_open(file, mode, *args, **kwargs)
            if mode == "r+b":
                calls.append(file)
                f.close()
                spy = mock.MagicMock()
                spy.__enter__.return_value = spy
                spy.__exit__.return_value = False
                spy.write.side_effect = OSError(28, "No space left on device")
                return spy
            return f

        with mock.patch("builtins.open", broken):
            events = self.all_events(nodes[2], nodes[2].download(file_id))
        self.assertEqual((events[-1].kind, len(calls)), (TRANSFER_FAILED, 2))
        self.assertRegex(events[-1].data["reason"], "can't write the file: .*No space")
        self.assertEqual((self.peer_failures(events), self.downloads(nodes[2])), ([], []))


class TestWaiting(FaultTestCase):

    BACK_SOON = dataclasses.replace(SMALL, SOURCE_WAIT_S=10, SOURCE_RETRY_S=0.3, RECONNECT_WAIT_S=0.2)

    def assertWrittenOnce(self, writes, path):
        size = path.stat().st_size
        self.assertEqual(sorted(writes), list(range(0, size, SMALL.CHUNK_SIZE)), "each chunk exactly once")

    def test_all_lost_and_back(self):
        """G8.10: both sources are cut off, twice, and come back: the rest is fetched, nothing twice, from both."""
        nodes = self.cluster(3, settings=self.BACK_SOON, hooks={i: TestHooks(delay_per_chunk_s=0.005) for i in range(2)})
        d, ids = nodes[2], {n.node_id for n in nodes[:2]}
        served, writes = self.count_served(nodes[:2]), self.spy_on_writes()
        path = make_random_file(self.tmp / "f", 299_500, seed=8100)
        transfer_id = d.download(self.share_from(nodes[:2], d, path))
        events, before = [], 0
        for _ in range(2):
            wait_until(lambda: len(served) >= before + 60, 5, "downloading")
            self.cut_off(d)
            events += self.until_waiting(d, transfer_id)
            before, chunks_here = len(served), len(writes)
            self.assertEqual(events[-1].data, {"transfer_id": transfer_id, "timeout_s": 10})
            self.assertTrue(0 < chunks_here < 300, chunks_here)
            status = d.transfers()[0]
            self.assertEqual((status.state, status.done_chunks), ("running", chunks_here))
            self.assertEqual(len(self.downloads(d)), 1, "the pieces are kept")
        events += self.all_events(d, transfer_id)
        self.assertCorrect(events[-1], path)
        self.assertWrittenOnce(writes, path)
        self.assertEqual({node_id for node_id, _ in served[before:]}, ids, "both send again")
        self.assertEqual([e.kind for e in events].count(TRANSFER_WAITING), 2)
        self.assertEqual(sorted(self.peer_failures(events)), sorted([*ids, *ids]))
        self.assertEqual(sum(events[-1].data["per_peer"].values()), 300)

    def test_back_as_a_new_node(self):
        """G8.10: the only source is closed. Somebody else with the file joins: the download goes on with them."""
        a, d = self.cluster(2, settings=self.BACK_SOON, hooks={0: TestHooks(delay_per_chunk_s=0.005)})
        served, writes = self.count_served([a]), self.spy_on_writes()
        path = make_random_file(self.tmp / "f", 100_000, seed=8101)
        transfer_id = d.download(self.share_from([a], d, path))
        wait_until(lambda: len(served) >= 30, 5, "downloading")
        a.stop()
        self.until_waiting(d, transfer_id)
        first = len(writes)
        new = self.node("again", self.BACK_SOON)
        new.share_file(path)
        new.connect("127.0.0.1", d.port)
        event = self.result(d, transfer_id)
        self.assertCorrect(event, path)
        self.assertWrittenOnce(writes, path)
        self.assertEqual(event.data["per_peer"], {a.node_id: first, new.node_id: 100 - first})

    def test_joined_source_gets_failed_chunks(self):
        """G8.10: a new source counts as one more to try, so a failed chunk isn't given back to the one that failed it."""
        chunks = ChunkQueue(1, [A], 3)
        self.assertEqual(chunks.take(A), 0)
        chunks.failed(0, A, "bad")
        chunks.join([B])
        self.assertIsNone(chunks.take(A, wait=False), "B hasn't tried it yet")
        self.assertEqual(chunks.take(B), 0)

    def test_two_answers_in_a_row(self):
        """G8.10: sources come back shortly after each other: one answer isn't enough, and the second list counts."""
        node = self.node(settings=dataclasses.replace(SMALL, SOURCE_WAIT_S=10))
        files = mock.Mock()
        files.find_sources.side_effect = [[], [A], [], [A], [A, B], [C]]
        self.assertEqual(Download(node, files, "f" * 64)._wait_for_sources(), [A, B])
        self.assertEqual(files.find_sources.call_count, 5)

    def test_time_limit_starts_again(self):
        """G8.10: a source that loses the connection after every 4 chunks: each new chunk renews the time limit."""
        settings = dataclasses.replace(SMALL, SOURCE_WAIT_S=0.8, SOURCE_RETRY_S=0.1)
        a, d = self.cluster(2, settings=settings, hooks={0: TestHooks(drop_connection_after_n_chunks=4)})
        writes, path = self.spy_on_writes(), make_random_file(self.tmp / "f", 40_000, seed=8102)
        t0 = time.monotonic()
        events = self.all_events(d, d.download(self.share_from([a], d, path)))
        self.assertCorrect(events[-1], path)
        self.assertGreater(time.monotonic() - t0, settings.SOURCE_WAIT_S, "longer than one limit, or this proves nothing")
        self.assertWrittenOnce(writes, path)
        self.assertEqual([e.kind for e in events].count(TRANSFER_WAITING), 9)
        self.assertEqual(events[-1].data["failures"], {a.node_id: 9})

    def test_stop_while_waiting(self):
        """G8.11: stop() ends a download that waits, at once, and leaves nothing behind."""
        settings = dataclasses.replace(SMALL, SOURCE_WAIT_S=60, SOURCE_RETRY_S=30)
        a, d = self.cluster(2, settings=settings, hooks={0: TestHooks(delay_per_chunk_s=0.005)})
        served = self.count_served([a])
        transfer_id = d.download(self.share_from([a], d, make_random_file(self.tmp / "f", 200_000, seed=8110)))
        wait_until(lambda: len(served) >= 20, 5, "downloading")
        a.stop()
        self.until_waiting(d, transfer_id)
        t0 = time.monotonic()
        d.stop()
        self.assertLess(time.monotonic() - t0, 1)
        event = self.result(d, transfer_id)
        self.assertEqual((event.kind, event.data["reason"]), (TRANSFER_FAILED, "the node is stopping"))
        self.assertEqual(self.downloads(d), [])

    def test_bad_source_is_not_used_again(self):
        """G8.11: after the wait, only the honest source is used, although the bad one answers too."""
        nodes = self.cluster(3, settings=self.BACK_SOON, hooks={0: TestHooks(corrupt_probability=1.0),
                                                              1: TestHooks(delay_per_chunk_s=0.005)})
        bad, honest, d = nodes
        served = self.count_served(nodes[:2])
        path = make_random_file(self.tmp / "f", 200_000, seed=8111)
        transfer_id = d.download(self.share_from(nodes[:2], d, path))
        wait_until(lambda: len(served) >= 40 and d._features["downloads"].transfers()[0].done_chunks >= 20, 5, "downloading")
        self.cut_off(d)
        events = self.until_waiting(d, transfer_id)
        self.assertEqual(sorted(self.peer_failures(events)), sorted([bad.node_id, honest.node_id]))
        before = len(served)
        wait_until(lambda: len(d.peers()) == 2, 5, "both are back")
        event = self.result(d, transfer_id)
        self.assertCorrect(event, path)
        self.assertEqual({node_id for node_id, _ in served[before:]}, {honest.node_id})

    def test_only_bad_sources(self):
        """G8.11: if every source sent nonsense, waiting is pointless: the download fails at once."""
        settings = dataclasses.replace(SMALL, SOURCE_WAIT_S=60, MAX_CHUNK_RETRIES=100)
        data = make_random_file(self.tmp / "f", 20_000, seed=8112).read_bytes()
        for name in ("wrong data", "not a frame"):
            with self.subTest(name):
                d = self.node(name, settings)
                source = FakeSource(self, d, data)
                honest = source.honest

                def answer(msg):
                    reply = honest(msg)
                    if msg["type"] == MANIFEST_REQUEST:
                        return reply
                    return (reply[0], bytes(len(reply[1]))) if name == "wrong data" else b"\xff" * 8

                source.answer = answer
                events = self.all_events(d, d.download(source.manifest.file_id), timeout=5)
                self.assertRegex(events[-1].data["reason"], "^nobody who has this file could send it: ")
                self.assertNotIn(TRANSFER_WAITING, [e.kind for e in events])
                self.assertEqual((self.peer_failures(events), self.downloads(d)), (["f" * 32], []))
                d.stop()


class TestBadData(FaultTestCase):

    def test_always_corrupt(self):
        """G8.4: a source that corrupts every chunk is dropped after 3, and the failures are reported."""
        nodes = self.cluster(4, hooks={0: TestHooks(corrupt_probability=1.0)})
        d, sources, liar = nodes[3], nodes[:3], nodes[0].node_id
        served = self.count_served(sources)
        self.hold_back(sources[1:], lambda _: sum(i == liar for i, _ in served) >= 3)
        path = make_random_file(self.tmp / "f", 60_000, seed=84)
        events = self.all_events(d, d.download(self.share_from(sources, d, path)))
        self.assertCorrect(events[-1], path)
        self.assertEqual(self.peer_failures(events), [liar])
        self.assertEqual(events[-1].data["failures"], {liar: SMALL.MAX_PEER_FAILURES})
        self.assertNotIn(liar, events[-1].data["per_peer"])
        by_liar = [index for node_id, index in served if node_id == liar]
        self.assertIn(len(by_liar), (3, 4))         # a 4th request may already be on its way
        self.assertEqual((len(set(by_liar)), len(served)), (len(by_liar), 60 + len(by_liar)))

    def test_two_liars(self):
        """G8.4: two bad sources can't use up a chunk's retries while an honest one hasn't been asked."""
        settings = dataclasses.replace(SMALL, MAX_CHUNK_RETRIES=2, REQUESTS_IN_FLIGHT=1)
        d = self.node(settings=settings)
        data = make_random_file(self.tmp / "f", 3000, seed=841).read_bytes()
        liars, honest = [FakeSource(self, d, data, node_id=i) for i in (A, B)], FakeSource(self, d, data, node_id=C)
        for liar in liars:
            def corrupt(msg, liar=liar):
                reply, payload = liar.honest(msg)
                return reply, bytes(len(payload))
            liar.answer = lambda msg, liar=liar, bad=corrupt: (bad if msg["type"] == CHUNK_REQUEST else liar.honest)(msg)
        ready = threading.Event()

        def slow(msg):
            if msg["type"] == CHUNK_REQUEST and not ready.is_set():     # the liars get every chance first
                wait_until(lambda: all(len(chunks_asked(liar)) >= 2 for liar in liars), 1, "both liars asked")
                ready.set()
            return honest.honest(msg)

        def chunks_asked(source):
            return [r["index"] for r in source.requests if r["type"] == CHUNK_REQUEST]

        honest.answer = slow
        events = self.all_events(d, d.download(honest.manifest.file_id))
        self.assertCorrect(events[-1], self.tmp / "f")
        self.assertEqual(events[-1].data["per_peer"], {C: 3})
        for liar in liars:
            self.assertEqual(len(chunks_asked(liar)), len(set(chunks_asked(liar))), "asked twice for the same chunk")

    def test_sometimes_corrupt(self):
        """G8.5: every source corrupts about 10% of its chunks, and the file is still correct."""
        nodes = self.cluster(4, hooks={i: TestHooks(corrupt_probability=0.1, seed=seed, delay_per_chunk_s=0.005)
                                       for i, seed in enumerate(SEEDS)})
        d, sources = nodes[3], nodes[:3]
        served = self.count_served(sources)

        def in_step(node):                      # for the first 20 chunks nobody runs ahead
            count = Counter(node_id for node_id, _ in list(served))
            return count[node.node_id] >= 20 or count[node.node_id] <= min(count[s.node_id] for s in sources)

        self.hold_back(sources, in_step)
        path = make_random_file(self.tmp / "f", 72_000, seed=85)
        written = self.spy_on_writes()
        events = self.all_events(d, d.download(self.share_from(sources, d, path)))
        self.assertCorrect(events[-1], path)
        self.assertEqual(events[-1].data["failures"], {s.node_id: 3 for s in sources})
        self.assertEqual((len(served), self.peer_failures(events)), (72 + 9, []))
        self.assertEqual(sorted(written), list(range(0, 72_000, 1000)))

    def test_impossible_chunk(self):
        """G8.7: every source refuses chunk 7: after 3 retries the download fails and names chunk 7."""
        path = make_random_file(self.tmp / "f", 30_000, seed=87)
        for n in (3, 1):
            with self.subTest(sources=n), local_cluster(n + 1, self.tmp / str(n), settings=SMALL) as nodes:
                d, sources, asked = nodes[n], nodes[:n], []

                def refuse(server):
                    real = server._chunk

                    def chunk(msg):
                        if msg["index"] != 7:
                            return real(msg)
                        asked.append(server.node.node_id)
                        return server._refuse(msg, "no")
                    server._chunk = chunk

                for source in sources:
                    refuse(source._features["chunk_server"])
                events = self.all_events(d, d.download(self.share_from(sources, d, path)))
                self.assertEqual(events[-1].kind, TRANSFER_FAILED)
                self.assertRegex(events[-1].data["reason"], "chunk 7 failed 4 times")
                self.assertEqual((len(asked), set(asked[:n])), (4, {s.node_id for s in sources}))
                self.assertEqual(self.downloads(d), [])


    def test_last_source_tries_again(self):
        """G8.7: B failed a chunk once. When A is lost, B gets that chunk again instead of waiting for A."""
        nodes = self.cluster(3, hooks={0: TestHooks(freeze_after_n_chunks=0)})
        a, b, d = nodes
        server, asked = b._features["chunk_server"], []
        real = server._chunk

        def chunk(msg):
            asked.append(msg["index"])
            return server._refuse(msg, "once") if asked == [msg["index"]] else real(msg)

        server._chunk = chunk
        path = make_random_file(self.tmp / "f", 10_000, seed=871)
        event = self.result(d, d.download(self.share_from([a, b], d, path)))
        self.assertCorrect(event, path)
        self.assertEqual((asked.count(asked[0]), len(asked)), (2, 11))
        self.assertEqual(event.data["failures"], {a.node_id: 1, b.node_id: 1})


class TestFrozenSources(FaultTestCase):

    def test_frozen(self):
        """G8.6: a source stops answering: its chunk times out, is fetched elsewhere, and the file is correct."""
        nodes = self.cluster(4, hooks={0: TestHooks(freeze_after_n_chunks=5)})
        d, sources, frozen = nodes[3], nodes[:3], nodes[0].node_id
        served = self.count_served(sources)
        self.hold_back(sources[1:], lambda _: sum(i == frozen for i, _ in served) == 5)
        path = make_random_file(self.tmp / "f", 60_000, seed=86)
        events = self.all_events(d, d.download(self.share_from(sources, d, path)))
        self.assertCorrect(events[-1], path)
        (failed,) = [e for e in events if e.kind == TRANSFER_PEER_FAILED]
        self.assertEqual((failed.data["node_id"], failed.data["reason"]), (frozen, "timed out"))
        self.assertEqual(events[-1].data["per_peer"][frozen], 5)
        self.assertEqual(sorted(index for _, index in served), list(range(60)))
        # The others finished long before. They had to wait for the frozen chunk to come back.
        self.assertTrue(1 <= events[-1].data["duration_s"] < 2, events[-1].data["duration_s"])

    def test_late_answer(self):
        """G8.8: a frozen source answers after its chunk went to another source: written once, counted once."""
        d = self.node()
        data = make_random_file(self.tmp / "f", 30_000, seed=88).read_bytes()
        frozen, *others = [FakeSource(self, d, data, node_id=i) for i in (A, B, C)]
        held, holding, again, answered = [], threading.Event(), threading.Event(), threading.Event()

        def freeze(msg):
            if msg["type"] != CHUNK_REQUEST:
                return frozen.honest(msg)
            held.append(msg["index"])
            holding.set()
            again.wait(5)                       # until another source has been asked for this chunk
            try:
                frozen.socks[-1].sendall(encode_frame(*frozen.honest(msg)))
            except OSError:
                pass                            # the downloader has already closed this connection
            answered.set()
            raise ConnectionClosed("done")

        def answer(source):
            def fn(msg):
                if msg["type"] == CHUNK_REQUEST:
                    holding.wait(5)
                if msg.get("index") in held:
                    again.set()
                    answered.wait(5)            # the late answer is on its way first
                return source.honest(msg)
            return fn

        frozen.answer = freeze
        for source in others:
            source.answer = answer(source)
        written = self.spy_on_writes()
        events = self.all_events(d, d.download(frozen.manifest.file_id))
        self.assertCorrect(events[-1], self.tmp / "f")
        self.assertTrue(answered.is_set() and len(held) == 1, f"held: {held}")
        self.assertEqual(sorted(written), list(range(0, 30_000, 1000)))
        per_peer = events[-1].data["per_peer"]
        self.assertEqual((set(per_peer) <= {B, C}, sum(per_peer.values())), (True, 30))

    def test_unfreeze(self):
        """G8.8: the same with real nodes: the frozen source wakes up while the download still runs."""
        hooks = TestHooks(freeze_after_n_chunks=3)
        nodes = self.cluster(4, hooks={0: hooks, 1: TestHooks(delay_per_chunk_s=0.02),
                                       2: TestHooks(delay_per_chunk_s=0.02)})
        d, sources, frozen = nodes[3], nodes[:3], nodes[0]
        served = self.count_served(sources)
        path = make_random_file(self.tmp / "f", 200_000, seed=881)
        file_id = self.share_from(sources, d, path)
        written = self.spy_on_writes()
        transfer_id, events = d.download(file_id), []

        def dropped():
            while not d.events.empty():
                events.append(d.events.get_nowait())
            return self.peer_failures(events)

        wait_until(dropped, 5, "the frozen source to be dropped")
        self.assertEqual(d.transfers()[0].state, "running")
        hooks.unfreeze.set()
        wait_until(lambda: sum(node_id == frozen.node_id for node_id, _ in served) == 4, 2, "the late answer")
        end = self.result(d, transfer_id)
        self.assertCorrect(end, path)
        self.assertEqual(sorted(written), list(range(0, 200_000, 1000)))
        self.assertEqual((end.data["per_peer"][frozen.node_id], sum(end.data["per_peer"].values())), (3, 200))

    def test_answer_at_the_deadline(self):
        """G8.8: answers that arrive just before, at or after the time limit are written once or not at all."""
        settings = dataclasses.replace(SMALL, CHUNK_TIMEOUT_S=0.2)
        written = self.spy_on_writes()
        path = make_random_file(self.tmp / "f", 6000, seed=882)
        late = TestHooks()
        with local_cluster(3, self.tmp / "nodes", settings=settings, hooks={0: late}) as nodes:
            file_id = self.share_from(nodes[:2], nodes[2], path)
            for ms in range(190, 206, 2):
                with self.subTest(delay_ms=ms):
                    late.delay_per_chunk_s = ms / 1000
                    written.clear()
                    event = self.result(nodes[2], nodes[2].download(file_id))
                    self.assertCorrect(event, path)
                    self.assertEqual(sorted(written), list(range(0, 6000, 1000)))
                    self.assertEqual(sum(event.data["per_peer"].values()), 6)


class TestChunkQueue(unittest.TestCase):

    def test_idle_worker_waits(self):
        """G8.6: with nothing left to take, a worker waits, and gets a chunk that is given back."""
        for how in ("give back", "failed", "done", "abort"):
            with self.subTest(how), ThreadPoolExecutor(1) as pool:
                chunks = ChunkQueue(1, [A, B], 3)
                self.assertEqual(chunks.take(A), 0)
                idle = pool.submit(chunks.take, B)
                wait_until(lambda: chunks._changed._waiters, 2, "B waiting")
                self.assertFalse(idle.done())
                {"give back": lambda: chunks.give_back(0), "failed": lambda: chunks.failed(0, A, "bad"),
                 "done": chunks.done, "abort": lambda: chunks.abort(OSError("disk"))}[how]()
                self.assertEqual(idle.result(2), None if how in ("done", "abort") else 0)

    def test_take_without_waiting(self):
        """G8.6: a worker that still holds a chunk never waits for another one, so two can't block each other."""
        chunks = ChunkQueue(2, [A, B], 3)
        self.assertEqual([chunks.take(A), chunks.take(B)], [0, 1])
        self.assertEqual([chunks.take(A, wait=False), chunks.take(B, wait=False)], [None, None])
        chunks.give_back(1)
        self.assertEqual(chunks.take(A, wait=False), 1)

    def test_failed_chunk_goes_elsewhere(self):
        """G8.7: a failed chunk goes back to the same source only when no other source is left to try."""
        chunks = ChunkQueue(2, [A, B], 3)
        self.assertEqual(chunks.take(A), 0)
        chunks.failed(0, A, "bad")
        self.assertEqual(chunks.take(A), 1)
        with ThreadPoolExecutor(1) as pool:
            idle = pool.submit(chunks.take, A)
            wait_until(lambda: chunks._changed._waiters, 2, "A waiting")
            self.assertFalse(idle.done(), "B hasn't tried chunk 0 yet")
            chunks.leave(B)                     # now A is the only one left
            self.assertEqual(idle.result(2), 0)
        for _ in range(3):
            self.assertIsNone(chunks.error)
            chunks.failed(0, A, "bad")
        self.assertIsInstance(chunks.error, SourceError)
        self.assertRegex(str(chunks.error), "chunk 0 failed 4 times, last: bad")
        self.assertIsNone(chunks.take(A))

    def test_random_faults(self):
        """G8.8: 8 workers with random faults: each chunk is done once, held by one worker, and nobody hangs."""
        for seed in range(30):
            with self.subTest(seed=seed), ThreadPoolExecutor(8) as pool:
                sources = [str(i) for i in range(8)]
                chunks, done, holding, lock = ChunkQueue(300, sources, 1000), Counter(), set(), threading.Lock()

                def work(source_id, chunks=chunks, done=done, holding=holding, lock=lock, seed=seed):
                    rng = random.Random(f"{seed}-{source_id}")
                    try:
                        while (index := chunks.take(source_id)) is not None:
                            with lock:
                                self.assertNotIn(index, holding)
                                holding.add(index)
                            fate = rng.random()
                            with lock:
                                holding.remove(index)
                                done[index] += fate >= 0.2
                            if fate >= 0.2:
                                chunks.done()
                            elif fate < 0.01 and source_id != "0":      # one source always survives
                                chunks.give_back(index)
                                return
                            else:
                                chunks.failed(index, source_id, "bad")
                    finally:
                        chunks.leave(source_id)

                for job in [pool.submit(work, s) for s in sources]:
                    job.result(10)
                self.assertTrue(chunks.finished)
                self.assertEqual(done, Counter(range(300)))


if __name__ == "__main__":
    unittest.main()
