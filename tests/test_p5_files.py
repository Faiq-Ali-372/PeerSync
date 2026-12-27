"""Gate G5: manifests and the file store (DEVELOPMENT_PLAN.md §4, §10 P5)."""

import builtins
import dataclasses
import hashlib
import json
import os
import queue
import random
import socket
import threading
import time
import tracemalloc
import unittest
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock

from peersync.app import build_node
from peersync.downloader import set_size
from peersync.events import FILE_AVAILABLE, MESSAGE_ACKED
from peersync.manifest import MAX_CHUNKS, build_manifest, chunk_range, manifest_id, verify_chunk
from peersync.protocol import (BROADCAST, FILE_ANNOUNCE, HAVE, HELLO, MAX_PAYLOAD_BYTES, WHO_HAS, make_msg, recv_frame,
                               send_frame)
from tests.helpers import (FAST, ThreadLeakCheck, local_cluster, make_random_file, set_handler, slow,
                           wait_until)

CHUNK = 1000
RAW_ID = "f" * 32
MAX_SIZE = MAX_CHUNKS * MAX_PAYLOAD_BYTES     # no larger file can have a valid chunk list


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class FileTestCase(unittest.TestCase):

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        check = ThreadLeakCheck()           # entered first, so it checks after every node has stopped
        check.__enter__()
        self.addCleanup(check.__exit__, None, None, None)

    def file(self, data: bytes, name="file.bin") -> Path:
        path = self.tmp / name
        path.write_bytes(data)
        return path

    def big_file(self, size, name="big.bin") -> Path:
        """A file of zeros. Not made with truncate(): on Windows that writes every byte to the
        disk, and such a load can slow down other tests that run at the same time."""
        path = self.tmp / name
        with open(path, "wb") as f:
            set_size(f, size)
        return path

    def node(self, name="A", data_dir=None, **settings):
        node = build_node(name, 0, str(data_dir or self.tmp / name), host="127.0.0.1",
                          settings=dataclasses.replace(FAST, **settings))
        self.addCleanup(node.stop)
        node.start()
        return node

    def cluster(self, n):
        cluster = local_cluster(n, self.tmp)
        nodes = cluster.__enter__()
        self.addCleanup(cluster.__exit__, None, None, None)
        return nodes

    def raw_peer(self, node) -> socket.socket:
        sock = socket.create_connection(("127.0.0.1", node.port), timeout=5)
        self.addCleanup(sock.close)
        send_frame(sock, make_msg(HELLO, node_id=RAW_ID, name="raw", listen_port=5000, kind="control", version=1))
        self.assertEqual(recv_frame(sock)[0]["type"], HELLO)
        wait_until(lambda: node.peers(), 2, "raw peer in table")
        return sock

    def remote(self, node) -> dict[str, set[str]]:
        return {f.file_id: f.holders for f in node.remote_files()}


class TestManifest(FileTestCase):

    def test_sizes(self):
        """G5.1: at every size boundary the chunks cover the file exactly, without gaps or overlaps."""
        for size, chunks, last in ((0, 0, None), (1, 1, 1), (CHUNK - 1, 1, CHUNK - 1), (CHUNK, 1, CHUNK),
                                   (CHUNK + 1, 2, 1), (3 * CHUNK, 3, CHUNK), (3 * CHUNK + 1, 4, 1)):
            with self.subTest(size=size):
                m = build_manifest(make_random_file(self.tmp / "f", size, seed=size), CHUNK)
                self.assertEqual((m.size, m.num_chunks, m.chunk_size, m.name), (size, chunks, CHUNK, "f"))
                ranges = [chunk_range(m, i) for i in range(m.num_chunks)]
                self.assertEqual([i for offset, length in ranges for i in range(offset, offset + length)],
                                 list(range(size)))
                if last:
                    self.assertEqual(ranges[-1][1], last)
                for bad in (-1, chunks):
                    with self.assertRaises(IndexError):
                        chunk_range(m, bad)

    def test_hashes(self):
        """G5.2: every hash and the file ID match a separate calculation, and a known test vector."""
        data = random.Random(52).randbytes(3 * CHUNK + 7)
        m = build_manifest(self.file(data), CHUNK)
        self.assertEqual(m.chunk_hashes, [sha(data[i:i + CHUNK]) for i in range(0, len(data), CHUNK)])
        self.assertEqual(m.file_sha256, sha(data))
        # The ID's text form, written out by hand from plan §4.
        text = '{"chunk_hashes":%s,"chunk_size":1000,"file_sha256":"%s","size":3007}' % (
            json.dumps(m.chunk_hashes).replace(" ", ""), sha(data))
        self.assertEqual(m.file_id, sha(text.encode()))
        self.assertEqual(manifest_id(m), m.file_id)
        self.assertEqual(build_manifest(self.file(b"abc"), CHUNK).file_sha256,
                         "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")
        empty = build_manifest(self.file(b""), CHUNK)
        self.assertEqual((empty.file_sha256, empty.chunk_hashes),
                         ("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", []))

    def test_verify_chunk(self):
        """G5.2: verify_chunk accepts only the right bytes, with the right length, at the right index."""
        data = random.Random(53).randbytes(2 * CHUNK + 5)
        m = build_manifest(self.file(data), CHUNK)
        chunks = [data[i:i + CHUNK] for i in range(0, len(data), CHUNK)]
        for i, chunk in enumerate(chunks):
            self.assertTrue(verify_chunk(m, i, chunk))
            self.assertTrue(verify_chunk(m, i, bytearray(chunk)))
            flipped = bytes([chunk[0] ^ 1]) + chunk[1:]
            for bad in (flipped, chunk[:-1], chunk + b"x", b"", chunks[(i + 1) % 3]):
                self.assertFalse(verify_chunk(m, i, bad))

    def test_changed_manifest(self):
        """G5.2: changing any part of a manifest, except the name, no longer matches its file ID."""
        m = build_manifest(self.file(bytes(3 * CHUNK)), CHUNK)
        for change in (dict(size=m.size - 1), dict(chunk_size=CHUNK + 1), dict(file_sha256=sha(b"x")),
                       dict(chunk_hashes=[sha(b"x"), *m.chunk_hashes[1:]]), dict(chunk_hashes=m.chunk_hashes[1:])):
            with self.subTest(list(change)):
                self.assertNotEqual(manifest_id(dataclasses.replace(m, **change)), m.file_id)
        self.assertEqual(manifest_id(dataclasses.replace(m, name="other")), m.file_id)

    def test_one_read_pass(self):
        """G5.3: building the manifest of a 50 MB file opens it once and reads exactly 50 MB."""
        size, opened, read = 50 * 1024 * 1024, [], []
        path, real_open = self.big_file(size), builtins.open

        def counting_open(file, *args, **kwargs):
            f = real_open(file, *args, **kwargs)
            opened.append(file)
            wrapper = mock.MagicMock(wraps=f)
            wrapper.__enter__.return_value = wrapper
            wrapper.__exit__.side_effect = lambda *a: f.close()

            def readinto(buffer):
                read.append(f.readinto(buffer))
                return read[-1]

            wrapper.readinto = readinto
            wrapper.read = wrapper.read1 = wrapper.seek = mock.Mock(side_effect=AssertionError("unexpected read"))
            return wrapper

        with mock.patch("builtins.open", counting_open):
            m = build_manifest(path, FAST.CHUNK_SIZE)
        self.assertEqual((len(opened), sum(read), m.size, m.num_chunks), (1, size, size, 50))

    @slow
    def test_bounded_memory(self):
        """G5.4: the manifest of a 500 MB file needs less than 20 MB of Python memory."""
        path = self.big_file(500 * 1024 * 1024)
        tracemalloc.start()
        try:
            m = build_manifest(path, FAST.CHUNK_SIZE)
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        self.assertEqual(m.num_chunks, 500)
        self.assertLess(peak, 20 * 1024 * 1024)

    def test_id_depends_on_content(self):
        """G5.5: the ID depends on content and chunk size, not on the name; one byte changes one chunk."""
        data = random.Random(55).randbytes(5 * CHUNK)
        m = build_manifest(self.file(data, "a.bin"), CHUNK)
        self.assertEqual(build_manifest(self.file(data, "b.txt"), CHUNK).file_id, m.file_id)
        self.assertNotEqual(build_manifest(self.tmp / "a.bin", CHUNK * 2).file_id, m.file_id)
        changed = bytearray(data)
        changed[2 * CHUNK + 5] ^= 1
        other = build_manifest(self.file(changed, "c.bin"), CHUNK)
        self.assertNotEqual((other.file_id, other.file_sha256), (m.file_id, m.file_sha256))
        self.assertEqual([i for i in range(5) if other.chunk_hashes[i] != m.chunk_hashes[i]], [2])


class TestSharing(FileTestCase):

    def test_bad_paths(self):
        """G5.6: a missing path, a folder or an empty path raises a clear error; the node keeps running."""
        a, b = self.cluster(2)
        for bad, error, text in ((self.tmp / "missing", FileNotFoundError, "not found"),
                                 (self.tmp, ValueError, "not a file"), ("", ValueError, "no file name"),
                                 ("  ", ValueError, "no file name")):
            with self.subTest(str(bad)), self.assertRaisesRegex(error, text):
                a.share_file(bad)
        self.assertEqual(a.shared_files(), [])
        file_id = a.share_file(str(self.file(b"ok")))
        wait_until(lambda: self.remote(b) == {file_id: {a.node_id}}, 2, "sharing still works")

    def test_share(self):
        """G5.7: a shared file is stored with its size and time, and announced to every peer once."""
        a, b, c = self.cluster(3)
        path = self.file(b"x" * 5000, "report.pdf")
        file_id = a.share_file(path)
        (shared,) = a.shared_files()
        self.assertEqual((shared.manifest, shared.path, shared.mtime_ns),
                         (build_manifest(path, FAST.CHUNK_SIZE), path.resolve(), path.stat().st_mtime_ns))
        self.assertEqual(a.share_file(path), file_id, "sharing again gives the same ID")
        a.broadcast(make_msg(BROADCAST))
        for node in (b, c):
            wait_until(lambda: node.remote_files(), 2, "announced")
            (remote,) = node.remote_files()
            self.assertEqual((remote.file_id, remote.name, remote.size, remote.holders),
                             (file_id, "report.pdf", 5000, {a.node_id}))
            events = [e.data for e in list(node.events.queue) if e.kind == FILE_AVAILABLE]
            self.assertEqual(events, [{"file_id": file_id, "name": "report.pdf", "size": 5000,
                                       "holders": [a.node_id]}])
        self.assertEqual(a.remote_files(), [])

    def test_problem_files_in_shared_folder(self):
        """G5.6: in shared/, a file that can't be read or has a strange name doesn't affect the others."""
        folder = self.tmp / "A" / "shared"
        folder.mkdir(parents=True)
        for name in ("a.txt", "b\udc80.txt", "c.txt", "locked.txt", "z.txt"):       # b: not valid Unicode
            (folder / name).write_bytes(name.encode("utf-8", "replace"))
        real_open = open

        def open_(file, *args, **kwargs):
            if Path(file).name == "locked.txt":
                raise PermissionError("in use by another program")
            return real_open(file, *args, **kwargs)

        with mock.patch.object(builtins, "open", open_), self.assertLogs("peersync.file_store", "WARNING") as logs:
            a = self.node("A")
            wait_until(lambda: len(a.shared_files()) == 4, 2, "4 of 5 files shared")
        self.assertEqual(len(logs.output), 1)
        self.assertIn("locked.txt", logs.output[0])
        b = self.node("B")
        b.connect("127.0.0.1", a.port)
        wait_until(lambda: len(b.remote_files()) == 4, 2, "a peer that joins later hears of all 4")
        self.assertEqual({f.name for f in b.remote_files()}, {"a.txt", "b?.txt", "c.txt", "z.txt"})

    def test_changed_file_replaces_entry(self):
        """G5.7: sharing a changed file again replaces its old entry."""
        a = self.node()
        old = a.share_file(self.file(b"old"))
        new = a.share_file(self.file(b"new!"))
        self.assertNotEqual(old, new)
        self.assertEqual([f.manifest.file_id for f in a.shared_files()], [new])

    def test_file_changes_while_hashing(self):
        """G5.7: a file that changes while it is being hashed is refused, not shared with wrong hashes."""
        a, path = self.node(), self.file(b"x" * 5000)

        def changing(*args):
            manifest = build_manifest(*args)
            with open(path, "ab") as f:
                f.write(b"more")
            return manifest

        with mock.patch("peersync.file_store.build_manifest", changing), self.assertRaisesRegex(OSError, "changed"):
            a.share_file(path)
        self.assertEqual(a.shared_files(), [])

    def test_shared_folder(self):
        """G5.7: everything in shared/ is shared at startup, and a peer that joins later learns about it."""
        folder = self.tmp / "A" / "shared"
        (folder / "subfolder").mkdir(parents=True)
        names = ["a.txt", "b.txt", "empty"]
        for name in names:
            (folder / name).write_bytes(name.encode() if name != "empty" else b"")
        a = self.node("A")
        wait_until(lambda: len(a.shared_files()) == 3, 3, "3 shared files")
        late = self.node("late")
        late.connect("127.0.0.1", a.port)
        wait_until(lambda: len(late.remote_files()) == 3, 2, "the late peer hears of all 3")
        self.assertEqual(sorted(f.name for f in late.remote_files()), names)
        self.assertTrue((self.tmp / "late" / "shared").is_dir(), "the folder is created")

    def test_restart(self):
        """G5.11: after a restart, finished downloads are shared again, but no unfinished .part file."""
        folder = self.tmp / "A" / "downloads"
        (folder / "subfolder").mkdir(parents=True)
        for name in ("done.txt", "done (1).txt", "half.txt.part"):
            (folder / name).write_bytes(name.encode())
        (self.tmp / "A" / "shared").mkdir()
        (self.tmp / "A" / "shared" / "mine.part").write_bytes(b"put here on purpose")
        a, b = self.node("A"), self.node("B")
        b.connect("127.0.0.1", a.port)
        names = ["done (1).txt", "done.txt", "mine.part"]
        wait_until(lambda: len(b.remote_files()) == 3, 2, "3 files")
        self.assertEqual(sorted(f.name for f in b.remote_files()), names)
        self.assertEqual(sorted(f.manifest.name for f in a.shared_files()), names)
        self.assertTrue((folder / "half.txt.part").exists())

    def test_holders(self):
        """G5.7: WHO_HAS is answered by exactly the 2 of 4 nodes that share the file; one leaves."""
        nodes = self.cluster(4)
        a, b, c, d = nodes
        answers = queue.Queue()
        set_handler(d, HAVE, lambda conn, msg, payload: answers.put((conn.peer_id, msg["file_id"], msg["size"])))
        path = self.file(b"x" * 100)
        file_id = a.share_file(path)
        self.assertEqual(b.share_file(path), file_id)
        c.share_file(self.file(b"another file", "other"))
        d.broadcast(make_msg(WHO_HAS, file_id=file_id))
        self.assertEqual({answers.get(timeout=2) for _ in range(2)},
                         {(a.node_id, file_id, 100), (b.node_id, file_id, 100)})
        with self.assertRaises(queue.Empty):
            answers.get(timeout=0.3)
        wait_until(lambda: self.remote(c) == {file_id: {a.node_id, b.node_id}}, 2, "C knows both holders")
        a.stop()
        wait_until(lambda: self.remote(c) == {file_id: {b.node_id}}, FAST.PEER_TIMEOUT_S, "A is no holder any more")
        b.stop()
        wait_until(lambda: self.remote(c) == {}, FAST.PEER_TIMEOUT_S, "nobody has the file")

    def test_file_gone(self):
        """G5.7: a deleted or edited file isn't offered, neither to WHO_HAS nor to a new peer, until it is back."""
        a, d = self.cluster(2)
        answers = queue.Queue()
        set_handler(d, HAVE, lambda conn, msg, payload: answers.put(msg["file_id"]))
        path, other = self.file(b"x" * 100), self.file(b"y" * 50, "other")
        file_id, other_id = a.share_file(path), a.share_file(other)
        times = path.stat()

        def offered() -> set[str]:
            """Asks for both files. The second one is always there, so its answer shows that A has handled both."""
            for i in (file_id, other_id):
                d.broadcast(make_msg(WHO_HAS, file_id=i))
            got = {answers.get(timeout=2)}
            while other_id not in got:
                got.add(answers.get(timeout=2))
            return got

        def restore():
            path.write_bytes(b"x" * 100)
            os.utime(path, ns=(times.st_atime_ns, times.st_mtime_ns))

        self.assertEqual(offered(), {file_id, other_id})
        for i, (name, change) in enumerate((
                ("deleted", path.unlink), ("shorter", lambda: path.write_bytes(b"x")),
                ("same size, new time", lambda: os.utime(path, ns=(0, times.st_mtime_ns + 10 ** 9))),
                ("a folder now", lambda: (path.unlink(), path.mkdir())))):
            with self.subTest(name):
                change()
                self.assertEqual(offered(), {other_id})
                late = self.node(f"late-{i}")
                late.connect("127.0.0.1", a.port)
                wait_until(lambda: other_id in self.remote(late), 2, "the late peer hears of the other file")
                self.assertNotIn(file_id, self.remote(late))        # A announces in the order of sharing
                late.stop()
                if path.is_dir():
                    path.rmdir()
                restore()
                self.assertEqual(offered(), {file_id, other_id})

    def test_who_has_on_busy_connection(self):
        """G5.7: HAVE isn't lost, and the reader isn't blocked, when the asking peer is slow to read."""
        a = self.node()
        file_id = a.share_file(self.file(b"x"))
        peer = self.raw_peer(a)

        def flood():
            for _ in range(20):
                a.send_to(RAW_ID, make_msg(BROADCAST), bytes(1 << 20))

        with ThreadPoolExecutor(1) as pool, peer:       # closing the peer frees the sender if a check fails
            job = pool.submit(flood)
            wait_until(a._conns[RAW_ID].send_lock.locked, 2, "the sender has started")
            for _ in range(100):
                send_frame(peer, make_msg(WHO_HAS, file_id=file_id))
            send_frame(peer, make_msg(FILE_ANNOUNCE, file_id="a" * 64, name="n", size=1))
            wait_until(lambda: "a" * 64 in self.remote(a), 2, "the reader isn't blocked")
            self.assertFalse(job.done(), "the connection was never busy, so this test proved nothing")
            # Answers may overtake the large messages. So read both to the end, or the sender would wait for ever.
            got, end = Counter(), time.monotonic() + 10
            while got[HAVE] < 100 or got[BROADCAST] < 20:
                self.assertLess(time.monotonic(), end, f"something is missing: {got}")
                got[recv_frame(peer)[0]["type"]] += 1
            job.result(5)
            self.assertEqual((got[HAVE], got[BROADCAST]), (100, 20))

    @slow
    def test_hashing_does_not_block_chat(self):
        """G5.8: while a 1 GB file is hashed, broadcast RTT stays below 200 ms (p95 of 50 messages)."""
        a, b = self.cluster(2)
        path = self.big_file(1 << 30)
        with ThreadPoolExecutor(1) as pool:
            job = pool.submit(a.share_file, path)
            wait_until(lambda: any(t.name.startswith("hash-") for t in threading.enumerate()), 2, "hashing")
            ids = []
            for i in range(50):
                ids.append(a.send_broadcast(str(i)))
                time.sleep(0.01)                # spreads the messages over the hashing time
            self.assertFalse(job.done(), "hashing ended too early to measure anything")
            rtts = {}

            def collect():
                while not a.events.empty():
                    event = a.events.get_nowait()
                    if event.kind == MESSAGE_ACKED:
                        rtts[event.data["msg_id"]] = event.data["rtt_ms"]
                return len(rtts) == 50

            wait_until(collect, 5, "50 ACKs")
            self.assertEqual(set(rtts), set(ids))
            self.assertLess(sorted(rtts.values())[47], 200)
            job.result(60)

    def test_stop_while_hashing(self):
        """G5.8: stop() cancels hashing at once; the waiting share_file() call gets an error."""
        a, path = self.node(), self.big_file(1 << 30)
        with ThreadPoolExecutor(1) as pool:
            job = pool.submit(a.share_file, path)
            wait_until(lambda: any(t.name.startswith("hash-") for t in threading.enumerate()), 2, "hashing")
            t0 = time.monotonic()
            a.stop()
            self.assertLess(time.monotonic() - t0, 0.5)
            with self.assertRaises(InterruptedError):
                job.result(1)


class TestRaces(FileTestCase):

    def test_concurrent_sharing(self):
        """G5.9: 10 threads share 10 files at once: exactly 10 correct entries and 10 announcements."""
        a, b = self.cluster(2)
        announced, start = queue.Queue(), threading.Barrier(10)
        set_handler(b, FILE_ANNOUNCE, lambda conn, msg, payload: announced.put((msg["file_id"], msg["name"])))
        paths = [make_random_file(self.tmp / f"f{i}", 200_000 + i, seed=i) for i in range(10)]

        def share(path):
            start.wait(5)
            return a.share_file(path)

        with ThreadPoolExecutor(10) as pool:
            ids = list(pool.map(share, paths, timeout=20))
        expected = {build_manifest(p, FAST.CHUNK_SIZE).file_id: p.name for p in paths}
        self.assertEqual(dict(zip(ids, (p.name for p in paths))), expected)
        self.assertEqual({f.manifest.file_id: f.path.name for f in a.shared_files()}, expected)
        self.assertEqual(sorted(announced.get(timeout=2) for _ in range(10)), sorted(expected.items()))
        with self.assertRaises(queue.Empty):
            announced.get(timeout=0.3)

    def test_same_file_shared_at_once(self):
        """G5.9: 10 threads share the same file at once: one entry and one announcement."""
        a, b = self.cluster(2)
        announced, start, path = queue.Queue(), threading.Barrier(10), self.file(b"x" * 100_000)
        set_handler(b, FILE_ANNOUNCE, lambda conn, msg, payload: announced.put(msg["file_id"]))

        def share(_):
            start.wait(5)
            return a.share_file(path)

        with ThreadPoolExecutor(10) as pool:
            ids = set(pool.map(share, range(10), timeout=20))
        self.assertEqual({f.manifest.file_id for f in a.shared_files()}, ids)
        self.assertEqual({announced.get(timeout=2)}, ids)
        with self.assertRaises(queue.Empty):
            announced.get(timeout=0.3)

    def test_share_while_peers_join(self):
        """G5.9: a file shared at the moment a peer joins is never missed, 20 times."""
        for round_no in range(20):
            a, b = self.node(f"a{round_no}"), self.node(f"b{round_no}")
            path, start = self.file(str(round_no).encode()), threading.Barrier(2)

            def share():
                start.wait(5)
                return a.share_file(path)

            def join():
                start.wait(5)
                b.connect("127.0.0.1", a.port)

            with self.subTest(round=round_no), ThreadPoolExecutor(2) as pool:
                shared, joined = pool.submit(share), pool.submit(join)
                joined.result(5)
                file_id = shared.result(5)
                wait_until(lambda: self.remote(b) == {file_id: {a.node_id}}, 2, "B knows the file")
            a.stop()
            b.stop()

    def test_joins_between_table_and_announcement(self):
        """G5.9: step by step, a peer that joins just before the announcement goes out hears of the file."""
        a, b = self.node("A"), self.node("B")
        real_broadcast = a.broadcast

        def late_broadcast(msg, wait=True):
            if msg["type"] == FILE_ANNOUNCE:
                b.connect("127.0.0.1", a.port)
                wait_until(lambda: self.remote(b), 2, "told on joining")
                return                          # so only the message sent on joining can have told it
            real_broadcast(msg, wait)

        a.broadcast = late_broadcast
        file_id = a.share_file(self.file(b"x"))
        self.assertEqual(self.remote(b), {file_id: {a.node_id}})

    def test_late_announcement_after_leaving(self):
        """G5.9: an announcement handled just after its sender left doesn't bring the holder back."""
        a = self.node()
        peer = self.raw_peer(a)
        conn = a._conns[RAW_ID]
        peer.close()
        wait_until(lambda: not a.peers(), 2, "the peer is gone")
        a._features["files"]._on_file(conn, make_msg(HAVE, file_id="b" * 64, name="n", size=1), b"")
        self.assertEqual(a.remote_files(), [])


class TestBadMessages(FileTestCase):

    def test_bad_announcements(self):
        """G5.10: FILE_ANNOUNCE and HAVE with wrong or missing fields are logged and never stored."""
        a = self.node()
        peer = self.raw_peer(a)
        good = dict(file_id="a" * 64, name="file", size=5)
        changes = [dict(file_id=v) for v in ("A" * 64, "g" * 64, "a" * 63, "a" * 65, "", None, 5, ["a" * 64])]
        changes += [dict(size=v) for v in (-1, 1.5, "5", None, True, 10**400, MAX_SIZE + 1)]
        changes += [dict(name=v) for v in ("", None, 5, ["x"], "x" * 256)]
        bad = [{**good, **change} for change in changes]
        bad += [{k: v for k, v in good.items() if k != missing} for missing in good]
        with self.assertLogs("peersync.file_store", "WARNING") as logs:
            for msg_type in (FILE_ANNOUNCE, HAVE):
                for fields in bad:
                    send_frame(peer, make_msg(msg_type, **fields))
            for wrong in (None, 5, ["a"]):
                send_frame(peer, make_msg(WHO_HAS, file_id=wrong))
            send_frame(peer, make_msg(HAVE, **{**good, "file_id": "c" * 64, "size": MAX_SIZE}))
            wait_until(lambda: a.remote_files(), 2, "the good one")
        self.assertEqual(len(logs.output), 2 * len(bad) + 3)
        self.assertEqual(self.remote(a), {"c" * 64: {RAW_ID}})
        self.assertEqual(len(a._features["files"]._remote), 1)


if __name__ == "__main__":
    unittest.main()
