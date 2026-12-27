"""Gate G6: chunk server and download from one source (DEVELOPMENT_PLAN.md §4, §10 P6)."""

import builtins
import dataclasses
import os
import random
import shutil
import socket
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest import mock

from peersync.connection import close_socket
from peersync.downloader import clean_name, create_part, set_size
from peersync.events import TRANSFER_DONE, TRANSFER_FAILED, TRANSFER_PEER_FAILED, TRANSFER_STARTED
from peersync.manifest import MAX_CHUNKS, build_manifest, chunk_range, file_sha256, manifest_id, verify_chunk
from peersync.protocol import (CHUNK_DATA, CHUNK_ERROR, CHUNK_REQUEST, ERROR, FILE_ANNOUNCE, HELLO, MANIFEST,
                               MANIFEST_REQUEST, PING, ConnectionClosed, encode_frame, make_msg, recv_frame,
                               send_frame)
from peersync.test_hooks import TestHooks
from tests.helpers import (FAST, SMALL, DownloadTestCase, FakeSource, count_open_sockets, local_cluster, make_random_file, sha256_file,
                           slow, wait_until)



class TestDownload(DownloadTestCase):

    def test_sizes(self):
        """G6.1: every boundary size, and 100 MB, downloads byte for byte identical."""
        a, b = self.cluster(settings=FAST)
        chunk = FAST.CHUNK_SIZE
        for size in (0, 1, chunk - 1, chunk, chunk + 1, 100 * chunk):
            with self.subTest(size=size):
                path = make_random_file(self.tmp / f"file-{size}", size, seed=size)
                file_id = self.share(a, b, path)
                transfer_id = b.download(file_id)
                event = self.result(b, transfer_id)
                self.assertEqual(event.kind, TRANSFER_DONE, event.data)
                saved = Path(event.data["path"])
                self.assertEqual((saved.parent, saved.name), (b.data_dir / "downloads", path.name))
                self.assertEqual((saved.stat().st_size, sha256_file(saved)), (size, sha256_file(path)))
                chunks = -(-size // chunk)
                per_peer = {a.node_id: chunks} if chunks else {}
                self.assertEqual((event.data["verified"], event.data["per_peer"]), (True, per_peer))
                self.assertGreater(event.data["duration_s"], 0)
                self.assertAlmostEqual(event.data["throughput_MBps"], size / 1e6 / event.data["duration_s"])
                status = b.transfers()[-1]
                self.assertEqual((status.transfer_id, status.file_id, status.name, status.size, status.done_chunks,
                                  status.total_chunks), (transfer_id, file_id, path.name, size, chunks, chunks))
        self.assertFalse([n for n in self.downloads(b) if n.endswith(".part")])

    def test_reserving_space_is_fast(self):
        """G6.1: creating a 500 MB file takes no time; it must not be filled with zeros first."""
        t0 = time.monotonic()
        part = create_part(self.tmp, "big", 500 * 1024 * 1024)
        self.assertLess(time.monotonic() - t0, 0.5)
        self.assertEqual((part.name, part.stat().st_size), ("big.part", 500 * 1024 * 1024))

    def test_downloader_pauses(self):
        """G6.1: a downloader that is busy for longer than PEER_TIMEOUT_S isn't cut off."""
        a, b = self.cluster()
        file_id = self.share(a, b, make_random_file(self.tmp / "f", 3000, seed=11))
        real_verify = verify_chunk

        def slow_verify(manifest, index, data):
            if index == 1:
                time.sleep(SMALL.PEER_TIMEOUT_S * 2.5)      # a slow disk or processor
            return real_verify(manifest, index, data)

        with mock.patch("peersync.downloader.verify_chunk", slow_verify):
            event = self.result(b, b.download(file_id))
        self.assertEqual(event.kind, TRANSFER_DONE, event.data)

    def test_started_event(self):
        """G6.1: transfer_started comes first and names the file, its size and the source."""
        a, b = self.cluster()
        file_id = self.share(a, b, make_random_file(self.tmp / "f", 2500, seed=1))
        while not b.events.empty():
            b.events.get_nowait()
        transfer_id = b.download(file_id)
        event = b.events.get(timeout=5)
        self.assertEqual((event.kind, event.data), (TRANSFER_STARTED, {
            "transfer_id": transfer_id, "file_id": file_id, "name": "f", "size": 2500, "sources": [a.node_id]}))
        self.assertEqual(self.result(b, transfer_id).kind, TRANSFER_DONE)

    def test_unknown_file(self):
        """G6.1: downloading a file nobody has fails with a clear reason."""
        a, b = self.cluster()
        self.assertFails(b, "a" * 64, "no sources")

    def test_final_check(self):
        """G6.1: damage that happens while writing is caught by the whole-file check."""
        a, b = self.cluster()
        file_id = self.share(a, b, make_random_file(self.tmp / "f", 5000, seed=2))
        with mock.patch("peersync.downloader.chunk_range", lambda m, i: (0, chunk_range(m, i)[1])):
            self.assertFails(b, file_id, "SHA-256")

    @slow
    def test_many_downloads(self):
        """G6.9: after 30 downloads in a row, threads and sockets are back at their starting values."""
        a, b = self.cluster()
        file_id = self.share(a, b, make_random_file(self.tmp / "f", 50_000, seed=3))
        start = (threading.active_count(), count_open_sockets(a), count_open_sockets(b))
        for _ in range(30):
            self.assertEqual(self.result(b, b.download(file_id)).kind, TRANSFER_DONE)
        wait_until(lambda: (threading.active_count(), count_open_sockets(a), count_open_sockets(b)) == start, 3,
                   "threads and sockets back at the start")
        self.assertEqual(self.downloads(b), sorted(["f", *(f"f ({n})" for n in range(1, 30))]))


class TestFileNames(DownloadTestCase):

    def test_path_traversal(self):
        """G6.2: dangerous names from a manifest are saved inside downloads/, and nowhere else."""
        b = self.node("x/y/z")                          # deep, so that ../.. would stay inside our folder
        downloads = b.data_dir / "downloads"
        names = ["../../evil.txt", "..\\..\\evil.txt", "C:\\Windows\\x.txt", "/etc/x", "CON", "a\0b", "",
                 "..", ".", "...", "C:evil", "nul.txt", "x.txt:stream", "a/", "com1.tar.gz", " . ", "a\nb", "\ud800"]
        for i, name in enumerate(names):
            with self.subTest(name=name):
                data = f"content {i}".encode()
                source = FakeSource(self, b, data, name="x", node_id=f"{i:032x}")
                source.answer = lambda msg, s=source, name=name: (
                    (s.manifest_msg(name=name if name != "\ud800" else "?"), b"")
                    if msg["type"] == MANIFEST_REQUEST else s.honest(msg))
                before = {p for p in self.tmp.rglob("*") if downloads not in p.parents and p != downloads}
                event = self.result(b, b.download(source.manifest.file_id))
                self.assertEqual(event.kind, TRANSFER_DONE, event.data)
                saved = Path(event.data["path"])
                self.assertEqual(saved.resolve().parent, downloads.resolve())
                self.assertEqual(saved.read_bytes(), data)
                self.assertIn(saved.name, self.downloads(b), "saved under another name than reported")
                after = {p for p in self.tmp.rglob("*") if downloads not in p.parents and p != downloads}
                self.assertEqual(after, before, "a file appeared outside downloads/")
                source.close()

    def test_clean_name(self):
        """G6.2: clean_name keeps normal names and makes every other name safe."""
        for name, expected in {
                "report.pdf": "report.pdf", "رپورٹ.pdf": "رپورٹ.pdf", ".gitignore": ".gitignore",
                "a b (1).tar.gz": "a b (1).tar.gz", "../../evil.txt": "evil.txt", "..\\..\\evil.txt": "evil.txt",
                "C:\\Windows\\x.txt": "x.txt", "/etc/x": "x", "": "download", "..": "download", "a/..": "download",
                "CON": "_CON", "con.txt": "_con.txt", "Aux .x": "_Aux.x", "COM1": "_COM1", "lpt9.a.b": "_lpt9.a.b",
                "CONSOLE.txt": "CONSOLE.txt", "a\0b": "a_b", "C:x": "C_x", "a?*<>|\"b": "a______b",
                "name. . ": "name", "\ud800x": "_x"}.items():
            self.assertEqual(clean_name(name), expected, repr(name))
        for long in ("x" * 300 + ".txt", "é" * 300, "x." + "y" * 300, "." * 300, "\U0001f600" * 100 + ".jpeg"):
            cleaned = clean_name(long)
            self.assertLessEqual(len(cleaned.encode()), 230)
            self.assertTrue(cleaned)
        self.assertTrue(clean_name("x" * 300 + ".txt").endswith("x.txt"))

    def test_name_collision(self):
        """G6.3: two different files named report.pdf both exist afterwards, neither overwritten."""
        a, b = self.cluster()
        contents = [b"first", b"second", b"third"]
        for i, content in enumerate(contents):
            (self.tmp / str(i)).mkdir()
            (self.tmp / str(i) / "report.pdf").write_bytes(content)
            file_id = self.share(a, b, self.tmp / str(i) / "report.pdf")
            self.result(b, b.download(file_id))
        names = ["report.pdf", "report (1).pdf", "report (2).pdf"]
        self.assertEqual([(b.data_dir / "downloads" / n).read_bytes() for n in names], contents)
        self.assertEqual(self.downloads(b), sorted(names))

    def test_name_collision_at_once(self):
        """G6.3: 8 different files with the same name, downloaded at the same moment, are all correct."""
        a, b = self.cluster()
        contents = [random.Random(i).randbytes(50_000) for i in range(8)]
        ids = []
        for i, content in enumerate(contents):
            (self.tmp / str(i)).mkdir()
            (self.tmp / str(i) / "same.bin").write_bytes(content)
            ids.append(self.share(a, b, self.tmp / str(i) / "same.bin"))
        start = threading.Barrier(8)

        def download(file_id):
            start.wait(5)
            return b.download(file_id)

        with ThreadPoolExecutor(8) as pool:
            transfer_ids = list(pool.map(download, ids, timeout=10))
        wait_until(lambda: all(t.state != "running" for t in b.transfers()), 20, "all 8 downloads")
        self.assertEqual({t.transfer_id: t.state for t in b.transfers()}, dict.fromkeys(transfer_ids, "done"))
        self.assertEqual(self.downloads(b), sorted(["same.bin", *(f"same ({n}).bin" for n in range(1, 8))]))
        saved = [(b.data_dir / "downloads" / n).read_bytes() for n in self.downloads(b)]
        self.assertEqual(sorted(saved), sorted(contents))


# P8 asks again after a bad answer. Here the first one is the last, so each test sees exactly one.
NO_RETRY = dataclasses.replace(SMALL, MAX_PEER_FAILURES=1)


class TestBadSource(DownloadTestCase):

    def written(self, node, run) -> list[bytes]:
        """Run something and return every block written to a file in downloads/."""
        blocks, real_open = [], builtins.open

        def spying_open(file, mode="r", *args, **kwargs):
            f = real_open(file, mode, *args, **kwargs)
            if "downloads" in str(file) and mode == "r+b":
                spy = mock.MagicMock(wraps=f)
                spy.__enter__.return_value = spy
                spy.__exit__.side_effect = lambda *a: f.close()
                spy.write.side_effect = lambda data: (blocks.append(bytes(data)), f.write(data))[1]
                return spy
            return f

        with mock.patch("builtins.open", spying_open):
            run()
        return blocks

    def test_bad_chunks_from_hooks(self):
        """G6.4: a wrong index, short, long or corrupted chunk is detected and never written."""
        data = random.Random(4).randbytes(5000)
        for change, reason in ((dict(wrong_index=True), "chunk 0: got chunk 1"),
                               (dict(wrong_length=-1), "chunk 0: wrong length 999"),
                               (dict(wrong_length=5), "chunk 0: wrong length 1005"),
                               (dict(corrupt_chunk_indices=frozenset({3})), "chunk 3: wrong SHA-256")):
            hooks = TestHooks(**change)
            with self.subTest(change), local_cluster(2, self.tmp, settings=NO_RETRY, hooks={0: hooks}) as (a, b):
                (self.tmp / "f").write_bytes(data)
                file_id = self.share(a, b, self.tmp / "f")
                blocks = self.written(b, lambda: self.assertFails(b, file_id, reason))
                good = 3 if "corrupt_chunk_indices" in change else 0
                self.assertEqual(blocks, [data[i * 1000:(i + 1) * 1000] for i in range(good)])

    def test_bad_replies(self):
        """G6.4: replies with a wrong file_id, index or type, or that aren't frames, end the download."""
        b = self.node(settings=NO_RETRY)
        source = FakeSource(self, b, bytes(2500))
        good = dict(file_id=source.manifest.file_id, index=0)
        cases = [((make_msg(CHUNK_DATA, **{**good, "file_id": "a" * 64}), bytes(1000)), "another file"),
                 ((make_msg(CHUNK_DATA, index=0), bytes(1000)), "another file"),
                 ((make_msg(CHUNK_DATA, **{**good, "index": False}), bytes(1000)), "got chunk False"),
                 ((make_msg(CHUNK_DATA, **{**good, "index": None}), bytes(1000)), "got chunk None"),
                 ((make_msg(CHUNK_DATA, **good), b""), "wrong length 0"),
                 ((make_msg(PING), b""), "expected CHUNK_DATA, got PING"),
                 ((make_msg(CHUNK_ERROR, **good, reason="no"), b""), "refused: no"),
                 ((make_msg(ERROR), b""), "refused"),
                 (b"\xff" * 8, "invalid header length")]
        for reply, reason in cases:
            with self.subTest(reason):
                source.answer = lambda msg: reply if msg["type"] == CHUNK_REQUEST else source.honest(msg)
                self.assertEqual(self.written(b, lambda: self.assertFails(b, source.manifest.file_id, reason)), [])

    def test_wrong_manifest(self):
        """G6.10: a changed chunk list is rejected before any chunk is requested."""
        b = self.node()
        source = FakeSource(self, b, random.Random(5).randbytes(2500))
        m = source.manifest
        changes = [dict(chunk_hashes=["a" * 64, *m.chunk_hashes[1:]]), dict(chunk_hashes=m.chunk_hashes[::-1]),
                   dict(chunk_hashes=m.chunk_hashes[:2]), dict(chunk_hashes=[*m.chunk_hashes, "a" * 64]),
                   dict(size=2501), dict(size=2999), dict(size=10 ** 18), dict(size=-1), dict(size="2500"),
                   dict(size=True), dict(chunk_size=999), dict(chunk_size=1001), dict(chunk_size=0),
                   dict(chunk_size=-1000), dict(chunk_size=1 << 40), dict(chunk_size=None),
                   dict(file_sha256="a" * 64), dict(file_sha256=None), dict(file_id="a" * 64), dict(name=None),
                   dict(chunk_hashes=None), dict(chunk_hashes="abc"), dict(chunk_hashes=[1, 2, 3])]
        for change in changes:
            with self.subTest(str(change)[:60]):
                source.requests.clear()
                source.answer = lambda msg: (source.manifest_msg(**change), b"")
                self.assertFails(b, m.file_id, "wrong chunk list")
                self.assertEqual([r["type"] for r in source.requests], [MANIFEST_REQUEST])
        source.answer = source.honest
        self.assertEqual(self.result(b, b.download(m.file_id)).kind, TRANSFER_DONE, "the honest list works")

    def test_impossible_manifest(self):
        """G6.10: a list invented together with its own matching ID still needs the right chunk count."""
        b = self.node()
        source = FakeSource(self, b, bytes(2500))
        for change in (dict(size=1500), dict(size=3500), dict(size=0), dict(chunk_hashes=[])):
            with self.subTest(change):
                invented = dataclasses.replace(source.manifest, **change)
                invented = dataclasses.replace(invented, file_id=manifest_id(invented))
                send_frame(source.control, make_msg(FILE_ANNOUNCE, file_id=invented.file_id, name="x", size=5))
                wait_until(lambda: any(f.file_id == invented.file_id for f in b.remote_files()), 2, "announced")
                source.has.add(invented.file_id)
                source.requests.clear()
                source.answer = lambda msg: (source.manifest_msg(**dataclasses.asdict(invented)), b"")
                self.assertFails(b, invented.file_id, "wrong number of chunks")
                self.assertEqual(len(source.requests), 1)


class TestServer(DownloadTestCase):

    def ask(self, sock, msg):
        send_frame(sock, msg)
        return recv_frame(sock)

    def data_socket(self, node):
        sock = socket.create_connection(("127.0.0.1", node.port), timeout=5)
        self.addCleanup(sock.close)
        send_frame(sock, make_msg(HELLO, node_id="e" * 32, name="raw", listen_port=5000, kind="data", version=1))
        return sock

    def test_bad_requests(self):
        """G6.5: bad requests get CHUNK_ERROR or ERROR, and the same connection keeps working."""
        a = self.node()
        data = random.Random(6).randbytes(2500)
        (self.tmp / "f").write_bytes(data)
        file_id, sock = a.share_file(self.tmp / "f"), self.data_socket(a)
        good = dict(file_id=file_id, index=2)
        bad = [dict(index=i) for i in (-1, 3, 10 ** 30, "abc", "0", None, 1.0, True, [0])]
        bad += [dict(file_id=i) for i in ("a" * 64, "", None, 5, ["x"], {"a": 1})]
        for change in bad:
            with self.subTest(change):
                reply, payload = self.ask(sock, make_msg(CHUNK_REQUEST, **{**good, **change}))
                self.assertEqual((reply["type"], payload), (CHUNK_ERROR, b""))
                reply, payload = self.ask(sock, make_msg(CHUNK_REQUEST, **good))
                self.assertEqual((reply["type"], reply["index"], payload), (CHUNK_DATA, 2, data[2000:]))
        for msg in (make_msg(MANIFEST_REQUEST, file_id="a" * 64), make_msg(MANIFEST_REQUEST), make_msg(PING),
                    {"type": "NEW"}, make_msg(HELLO)):
            self.assertEqual(self.ask(sock, msg)[0]["type"], ERROR)
        self.assertEqual(self.ask(sock, make_msg(CHUNK_REQUEST))[0]["type"], CHUNK_ERROR)
        self.assertEqual(self.ask(sock, make_msg(MANIFEST_REQUEST, file_id=file_id))[0]["type"], MANIFEST)

    def test_garbage_on_data_connection(self):
        """G6.5: bytes that are no frame end only that data connection, with a warning."""
        a = self.node()
        (self.tmp / "f").write_bytes(b"public")
        file_id, sock = a.share_file(self.tmp / "f"), self.data_socket(a)
        with self.assertLogs("peersync.chunk_server", "WARNING"):
            sock.sendall(b"\xff" * 100)
            with self.assertRaises((ConnectionClosed, ConnectionError)):
                recv_frame(sock)
        self.assertEqual(self.ask(self.data_socket(a), make_msg(CHUNK_REQUEST, file_id=file_id, index=0))[1], b"public")

    def test_only_shared_files(self):
        """G6.6: a file that isn't shared can't be reached, and no request makes the server open it."""
        a = self.node()
        secret = self.tmp / "secret.txt"
        secret.write_bytes(b"secret")
        (self.tmp / "f").write_bytes(b"public")
        file_id, sock = a.share_file(self.tmp / "f"), self.data_socket(a)
        secret_id = build_manifest(secret, SMALL.CHUNK_SIZE).file_id
        opened, real_open = [], builtins.open

        def spying_open(file, *args, **kwargs):
            opened.append(Path(file).name)
            return real_open(file, *args, **kwargs)

        with mock.patch("builtins.open", spying_open):
            for wrong in (secret_id, str(secret), "../secret.txt", "..\\..\\secret.txt", "secret.txt", file_id.upper()):
                for msg_type in (MANIFEST_REQUEST, CHUNK_REQUEST):
                    reply, payload = self.ask(sock, make_msg(msg_type, file_id=wrong, index=0, path=str(secret)))
                    self.assertIn(reply["type"], (ERROR, CHUNK_ERROR))
                    self.assertEqual(payload, b"")
            self.assertEqual(opened, [])
            self.assertEqual(self.ask(sock, make_msg(CHUNK_REQUEST, file_id=file_id, index=0))[1], b"public")
        self.assertEqual(opened, ["f"])

    def test_file_changed(self):
        """G6.7: a file edited, shortened or deleted during the download ends it cleanly."""
        for name, change, reason in (
                ("edited", lambda p: p.write_bytes(bytes(5000)), "file changed"),
                ("longer", lambda p: p.write_bytes(p.read_bytes() + b"x"), "file changed"),
                ("deleted", lambda p: p.unlink(), "can't be read"),
                ("edited, old time kept", lambda p: (st := p.stat(), p.write_bytes(bytes(5000)),
                                                     os.utime(p, ns=(st.st_atime_ns, st.st_mtime_ns))), "chunk 3: wrong")):
            with self.subTest(name), local_cluster(2, self.tmp, settings=NO_RETRY) as (a, b):
                path = make_random_file(self.tmp / "f", 5000, seed=7)
                file_id = self.share(a, b, path)
                server = a._features["chunk_server"]
                real_chunk = server._chunk

                def chunk(msg):
                    if msg["index"] == 3:
                        change(path)
                    return real_chunk(msg)

                server._chunk = chunk
                self.assertFails(b, file_id, reason)
                self.assertEqual(b.transfers()[0].done_chunks, 3)

    def test_too_many_chunks(self):
        """G6.5: a file whose chunk list can't fit in one message is refused; the largest allowed one fits."""
        a = self.node(settings=dataclasses.replace(FAST, CHUNK_SIZE=1))
        (self.tmp / "big").write_bytes(bytes(MAX_CHUNKS + 1))
        with self.assertRaisesRegex(ValueError, "too large"):
            a.share_file(self.tmp / "big")
        longest = "x" * 100 + ".bin"
        (self.tmp / longest).write_bytes(bytes(MAX_CHUNKS))
        file_id = a.share_file(self.tmp / longest)
        reply = a._features["chunk_server"]._manifest({"file_id": file_id})
        self.assertEqual(len(reply["chunk_hashes"]), MAX_CHUNKS)
        encode_frame(reply)                     # would raise if it were too long


class TestFaults(DownloadTestCase):

    def test_source_dies(self):
        """G6.8: a source killed at 50% makes the download fail without leftovers; the node stays healthy."""
        a, b, c = self.cluster(3)
        file_id = self.share(a, b, make_random_file(self.tmp / "f", 100_000, seed=8))
        server = a._features["chunk_server"]
        real_chunk = server._chunk

        def chunk(msg):
            if msg["index"] == 50:              # crash: every socket closes without a goodbye
                with a.peers_lock:
                    socks = [a._listener, *a._raw_socks, *(conn.sock for conn in a._open)]
                for sock in socks:
                    close_socket(sock)
            return real_chunk(msg)

        server._chunk = chunk
        self.assertFails(b, file_id, ".", timeout=5)
        self.assertEqual(b.transfers()[0].done_chunks, 50)
        other = self.share(c, b, make_random_file(self.tmp / "g", 5000, seed=9))
        self.assertEqual(self.result(b, b.download(other)).kind, TRANSFER_DONE)

    def test_silent_and_slow_sources(self):
        """G6.8: a source that says nothing, or drips single bytes, fails after CHUNK_TIMEOUT_S."""
        b = self.node()
        source = FakeSource(self, b, bytes(2500))
        chunk = encode_frame(*source.honest({"type": CHUNK_REQUEST, "index": 0}))
        for name, reply in (("silent", None), ("dripping", chunk)):
            for bad_type in (MANIFEST_REQUEST, CHUNK_REQUEST):
                with self.subTest(name, on=bad_type):
                    source.answer = lambda msg: reply if msg["type"] == bad_type else source.honest(msg)
                    t0 = time.time()
                    events = self.all_events(b, b.download(source.manifest.file_id), timeout=5)
                    # The source is given up at this moment. After that, the download may still wait for others.
                    given_up = next(e for e in events if e.kind == TRANSFER_PEER_FAILED)
                    self.assertAlmostEqual(given_up.ts - t0, SMALL.CHUNK_TIMEOUT_S, delta=0.5)
                    self.assertEqual(events[-1].kind, TRANSFER_FAILED)
                    self.assertRegex(events[-1].data["reason"], "timed out|too long")
                    self.assertEqual(self.downloads(b), [], "a failed download left a file behind")
                    wait_until(lambda: not b._raw_socks, 2, "data connection closed")
                    for sock in list(source.socks):
                        close_socket(sock)

    def test_stop_during_download(self):
        """G6.8: stop() ends a running download at once, on both sides, without leftovers."""
        settings = dataclasses.replace(SMALL, CHUNK_TIMEOUT_S=10)
        b = self.node(settings=settings)
        source = FakeSource(self, b, bytes(2500))
        source.answer = lambda msg: source.honest(msg) if msg["type"] == MANIFEST_REQUEST else None
        transfer_id = b.download(source.manifest.file_id)
        wait_until(lambda: len(source.requests) == 1 + SMALL.REQUESTS_IN_FLIGHT, 2, "waiting for a chunk")
        self.assertEqual(self.downloads(b), ["file.bin.part"])
        close_socket(source.control)            # so stop() has no goodbye to wait for
        t0 = time.monotonic()
        b.stop()
        self.assertLess(time.monotonic() - t0, 0.5)
        self.assertEqual(self.downloads(b), [])
        self.assertEqual(self.result(b, transfer_id).kind, TRANSFER_FAILED)

    def test_stop_during_final_check(self):
        """G6.8: stop() also ends the whole-file check, and the unchecked file is deleted."""
        a, b = self.cluster()
        file_id = self.share(a, b, make_random_file(self.tmp / "f", 5000, seed=68))
        stoppers = []

        def stop_first(*args):
            stoppers.append(threading.Thread(target=b.stop))
            stoppers[0].start()
            wait_until(b.stopping.is_set, 2, "stop() has begun")
            return file_sha256(*args)

        with mock.patch("peersync.downloader.file_sha256", stop_first):
            event = self.result(b, b.download(file_id))
        stoppers[0].join(5)
        self.assertFalse(stoppers[0].is_alive())
        self.assertEqual(event.kind, TRANSFER_FAILED)
        self.assertIn("stopped while checking", event.data["reason"])
        self.assertEqual(self.downloads(b), [])

    def test_vanished_downloader(self):
        """G6.8: the server drops a silent data connection after PEER_TIMEOUT_S."""
        a = self.node()
        sock = socket.create_connection(("127.0.0.1", a.port), timeout=5)
        self.addCleanup(sock.close)
        t0 = time.monotonic()
        send_frame(sock, make_msg(HELLO, node_id="e" * 32, name="raw", listen_port=5000, kind="data", version=1))
        with self.assertRaises((ConnectionClosed, ConnectionError)):
            recv_frame(sock)
        self.assertAlmostEqual(time.monotonic() - t0, SMALL.PEER_TIMEOUT_S, delta=0.4)

    def test_disk_full(self):
        """G6.8: if the space for the file can't be reserved, the download fails without leftovers."""
        a, b = self.cluster()
        file_id = self.share(a, b, make_random_file(self.tmp / "f", 5000, seed=10))
        too_big = shutil.disk_usage(self.tmp).free * 2
        with mock.patch("peersync.downloader.set_size", lambda f, size: set_size(f, too_big)):
            self.assertFails(b, file_id, "space")


if __name__ == "__main__":
    unittest.main()
