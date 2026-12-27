"""Shared test tools (DEVELOPMENT_PLAN.md §11).

Every test file uses these instead of writing its own versions:

- wait_until        wait for a condition instead of sleeping
- slow              mark a test that `run_gate --fast` should skip
- FAST              Settings with short timeouts so liveness tests run quickly
- make_random_file  reproducible random file content from a seed
- sha256_file       independent SHA-256 used to check results
- ThreadLeakCheck   fail a test that leaves threads running
- free_port         a TCP port on 127.0.0.1 that is free right now
- local_cluster     start n connected nodes on 127.0.0.1 and always stop them
- count_open_sockets  sockets a node holds right now
- no_threads        makes the system refuse to start certain threads
- precise_sleep     makes time.sleep() exact on Windows, also before Python 3.11
- FakeSource        a hand-made peer that can answer data requests with anything
- DownloadTestCase  base class with the steps every download test needs
"""

import contextlib
import ctypes
import dataclasses
import functools
import hashlib
import os
import random
import socket
import threading
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Callable, Iterator, TypeVar
from unittest import mock

from peersync.app import build_node
from peersync.config import Settings
from peersync.connection import close_socket
from peersync.events import TRANSFER_DONE, TRANSFER_FAILED
from peersync.manifest import build_manifest, chunk_range
from peersync.node import Node
from peersync.protocol import (CHUNK_DATA, FILE_ANNOUNCE, HAVE, HELLO, MANIFEST, MANIFEST_REQUEST, WHO_HAS,
                               ConnectionClosed, make_msg, recv_frame, send_frame)
from peersync.test_hooks import TestHooks

T = TypeVar("T")

FAST_ENV = "PEERSYNC_FAST"          # run_gate --fast sets this to "1"
POLL_INTERVAL_S = 0.01              # how often wait_until re-checks its condition
_FILE_BLOCK = 1024 * 1024           # read/write block for the file helpers

# Short timings for tests (plan §11). Still valid: PEER_TIMEOUT_S > 2 * PING_INTERVAL_S.
FAST = Settings(
    PING_INTERVAL_S=0.2,
    PEER_TIMEOUT_S=0.8,
    HANDSHAKE_TIMEOUT_S=1,
    CHUNK_TIMEOUT_S=1,
    WHO_HAS_WAIT_S=0.3,
    SOURCE_WAIT_S=0.3,
    SOURCE_RETRY_S=0.05,
)


SMALL = dataclasses.replace(FAST, CHUNK_SIZE=1000)      # many chunks from small files


def wait_until(cond: Callable[[], T], timeout: float, msg: str = "condition") -> T:
    """Call cond() every POLL_INTERVAL_S until it returns a truthy value; return that value.

    cond() is always called at least once, even with timeout=0. Raises TimeoutError
    with `msg` if it never becomes truthy. Exceptions raised by cond() propagate.
    """
    deadline = time.monotonic() + timeout
    while True:
        value = cond()
        if value:
            return value
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f"timed out after {timeout}s waiting for: {msg}")
        time.sleep(min(POLL_INTERVAL_S, remaining))


def slow(test_method: Callable) -> Callable:
    """Mark a test as slow: it is skipped when run_gate runs with --fast.

    The environment is checked when the test runs (not at import time), so the
    decorator also works for test classes created inside other tests.
    """
    @functools.wraps(test_method)
    def wrapper(*args, **kwargs):
        if os.environ.get(FAST_ENV) == "1":
            raise unittest.SkipTest("slow test skipped (--fast)")
        return test_method(*args, **kwargs)

    wrapper.slow = True
    return wrapper


def make_random_file(path: os.PathLike | str, size: int, seed: int) -> Path:
    """Write `size` reproducible random bytes to `path`. Same seed gives the same content."""
    if size < 0:
        raise ValueError(f"size must be >= 0, got {size}")
    rng = random.Random(seed)
    path = Path(path)
    with open(path, "wb") as f:
        remaining = size
        while remaining:
            n = min(_FILE_BLOCK, remaining)
            f.write(rng.randbytes(n))
            remaining -= n
    return path


def sha256_file(path: os.PathLike | str) -> str:
    """SHA-256 hex digest of a file, read in blocks (never the whole file at once)."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while block := f.read(_FILE_BLOCK):
            h.update(block)
    return h.hexdigest()


def free_port() -> int:
    """Return a TCP port on 127.0.0.1 that is free at this moment.

    Another process could take it before the caller binds, so prefer binding to
    port 0 directly. This is for tests that need a known-free port number.
    """
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class ThreadLeakCheck:
    """Context manager that fails if threads started inside it are still alive afterwards.

    New threads get `grace_s` seconds (2 s by default, plan §11) to finish after the
    block ends. If the block itself raised, that exception is kept and the leak
    check is skipped, so a real failure is never hidden behind a leak report.
    """

    def __init__(self, grace_s: float = 2.0):
        self.grace_s = grace_s
        self._before: set[threading.Thread] = set()

    def __enter__(self) -> "ThreadLeakCheck":
        self._before = set(threading.enumerate())
        return self

    def _new_alive(self) -> list[threading.Thread]:
        return [t for t in threading.enumerate() if t not in self._before and t.is_alive()]

    def __exit__(self, exc_type, exc, tb) -> bool:
        if exc_type is not None:
            return False
        try:
            wait_until(lambda: not self._new_alive(), self.grace_s, "new threads to exit")
        except TimeoutError:
            names = ", ".join(sorted(t.name for t in self._new_alive()))
            raise AssertionError(
                f"thread leak: still alive {self.grace_s}s after the test: {names}") from None
        return False


@contextlib.contextmanager
def local_cluster(n: int, tmp: os.PathLike | str, settings: Settings = FAST,
                  hooks: dict[int, TestHooks] | None = None,
                  upload_limits: dict[int, float] | None = None) -> Iterator[list[Node]]:
    """Start n fully connected nodes on 127.0.0.1 and stop them all at the end.

    `hooks` maps a node's position to its TestHooks, `upload_limits` to its limit in bytes/s. Each node connects only to the
    first one; discovery does the rest.
    """
    nodes: list[Node] = []
    try:
        for i in range(n):
            node = build_node(f"node{i}", 0, str(Path(tmp) / f"node{i}"), host="127.0.0.1",
                              settings=settings, test_hooks=(hooks or {}).get(i),
                              upload_limit_bps=(upload_limits or {}).get(i))
            nodes.append(node)
            node.start()
            if i > 0:
                node.connect("127.0.0.1", nodes[0].port)
        wait_until(lambda: is_mesh(nodes), 5, f"mesh of {n} nodes")
        yield nodes
    finally:
        for node in nodes:
            node.stop()


def set_handler(node: Node, msg_type: str, fn: Callable) -> None:
    """Replace a feature's handler, for tests that only need some message type to send."""
    with node.peers_lock:
        node._handlers[msg_type] = fn


def is_mesh(nodes: list[Node]) -> bool:
    """Does every node know every other, with exactly one connection to each?"""
    ids = {node.node_id for node in nodes}
    return all({p.node_id for p in node.peers()} == ids - {node.node_id}
               and count_open_sockets(node) == len(nodes) for node in nodes)      # +1 listener


def count_open_sockets(node: Node) -> int:
    """Listener + handshakes and data connections + control connections that are really open."""
    with node.peers_lock:
        # A set: a socket is briefly in two places while its handshake ends.
        socks = {node._listener, *node._raw_socks, *(c.sock for c in node._open)}
    return sum(1 for s in socks if s is not None and s.fileno() != -1)


@contextlib.contextmanager
def no_threads(prefix: str) -> Iterator[list[str]]:
    """Starting a thread whose name begins with `prefix` fails, as when the system has none left.

    Gives the list of the threads that were refused.
    """
    refused, real_start = [], threading.Thread.start

    def start(thread):
        if thread.name.startswith(prefix):
            refused.append(thread.name)
            raise RuntimeError("can't start new thread")
        real_start(thread)

    with mock.patch.object(threading.Thread, "start", start):
        yield refused


@contextlib.contextmanager
def precise_sleep() -> Iterator[None]:
    """Before Python 3.11, time.sleep() on Windows moves in steps of 15.6 ms, so a simulated
    delay of 50 ms really takes 62.5 ms. This asks Windows for steps of 1 ms."""
    if os.name != "nt":
        yield
        return
    winmm = ctypes.WinDLL("winmm")
    winmm.timeBeginPeriod(1)
    try:
        yield
    finally:
        winmm.timeEndPeriod(1)


class FakeSource:
    """A hand-made peer that announces a file and answers data requests any way a test likes.

    answer(msg) returns (reply, payload), or None to say nothing. `requests` lists what was asked.
    """

    def __init__(self, test, node, data: bytes, name="file.bin", answer=None, node_id="f" * 32):
        path = test.tmp / f"fake-{node_id[:4]}"
        path.write_bytes(data)
        self.data, self.requests, self.socks = data, [], []
        self.manifest = dataclasses.replace(build_manifest(path, node.settings.CHUNK_SIZE), name=name)
        self.answer = answer or self.honest
        self.has = {self.manifest.file_id}      # the files it says it has
        self.server = socket.create_server(("127.0.0.1", 0))
        self.thread = threading.Thread(target=self._accept, name="fake-source", daemon=True)
        self.thread.start()
        self.control = socket.create_connection(("127.0.0.1", node.port), timeout=5)
        send_frame(self.control, make_msg(HELLO, node_id=node_id, name="fake", kind="control", version=1,
                                          listen_port=self.server.getsockname()[1]))
        test.assertEqual(recv_frame(self.control)[0]["type"], HELLO)
        self.control_thread = threading.Thread(target=self._answer_who_has, name="fake-control", daemon=True)
        self.control_thread.start()
        test.addCleanup(self.close)
        send_frame(self.control, make_msg(FILE_ANNOUNCE, file_id=self.manifest.file_id, name="x", size=len(data)))
        wait_until(lambda: any(f.file_id == self.manifest.file_id for f in node.remote_files()), 2, "announced")

    def honest(self, msg):
        if msg["type"] == MANIFEST_REQUEST:
            return self.manifest_msg(), b""
        offset, length = chunk_range(self.manifest, msg["index"])
        return (make_msg(CHUNK_DATA, file_id=self.manifest.file_id, index=msg["index"]),
                self.data[offset:offset + length])

    def manifest_msg(self, **changes) -> dict:
        return make_msg(MANIFEST, **{**dataclasses.asdict(self.manifest), **changes})

    def _answer_who_has(self):
        self.control.settimeout(None)
        try:
            while True:
                msg, _ = recv_frame(self.control)
                if msg["type"] == WHO_HAS and msg["file_id"] in self.has:
                    send_frame(self.control, make_msg(HAVE, file_id=msg["file_id"], name="x", size=len(self.data)))
        except (ConnectionClosed, OSError):
            pass

    def _accept(self):
        while True:
            try:
                sock, _ = self.server.accept()
                self.socks.append(sock)
                while True:                     # one data connection at a time is enough here
                    msg, _ = recv_frame(sock)
                    if msg["type"] == HELLO:
                        assert msg["kind"] == "data"
                        continue
                    self.requests.append(msg)
                    reply = self.answer(msg)
                    if isinstance(reply, bytes):
                        for i in range(len(reply)):         # drips one byte at a time
                            sock.sendall(reply[i:i + 1])
                            time.sleep(0.05)
                    elif reply is not None:
                        send_frame(sock, *reply)
            except (ConnectionClosed, OSError):
                if self.server.fileno() == -1:
                    return
            finally:
                for s in self.socks:
                    s.close()

    def close(self):
        close_socket(self.server)
        for sock in [self.control, *self.socks]:
            close_socket(sock)
        self.thread.join(5)
        self.control_thread.join(5)


class DownloadTestCase(unittest.TestCase):

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        check = ThreadLeakCheck()           # entered first, so it checks after every node has stopped
        check.__enter__()
        self.addCleanup(check.__exit__, None, None, None)

    def cluster(self, n=2, settings=SMALL, hooks=None):
        cluster = local_cluster(n, self.tmp, settings=settings, hooks=hooks)
        nodes = cluster.__enter__()
        self.addCleanup(cluster.__exit__, None, None, None)
        return nodes

    def node(self, data_dir="n", settings=SMALL):
        node = build_node("n", 0, str(self.tmp / data_dir), host="127.0.0.1", settings=settings)
        self.addCleanup(node.stop)
        node.start()
        return node

    def share(self, source, downloader, path) -> str:
        file_id = source.share_file(path)
        wait_until(lambda: any(f.file_id == file_id for f in downloader.remote_files()), 2, "announced")
        return file_id

    def result(self, node, transfer_id, timeout=20):
        """Wait for the end of a download. Returns its last event and checks it is the only one."""
        ends = []

        def ended():
            while not node.events.empty():
                event = node.events.get_nowait()
                if event.kind in (TRANSFER_DONE, TRANSFER_FAILED) and event.data["transfer_id"] == transfer_id:
                    ends.append(event)
            return ends

        wait_until(ended, timeout, "the download to end")
        self.assertEqual(len(ends), 1)
        status = next(t for t in node.transfers() if t.transfer_id == transfer_id)
        self.assertEqual(status.state, "done" if ends[0].kind == TRANSFER_DONE else "failed")
        self.assertIsNotNone(status.finished_at)
        return ends[0]

    def share_from(self, sources, downloader, path) -> str:
        """Share the same file from several nodes."""
        (file_id,) = {source.share_file(path) for source in sources}
        wait_until(lambda: any(f.file_id == file_id and f.holders >= {s.node_id for s in sources}
                               for f in downloader.remote_files()), 3, "all sources announced")
        return file_id

    def count_served(self, nodes) -> list[tuple[str, int]]:
        """Record every chunk each node serves as (node_id, index)."""
        served = []
        for node in nodes:
            server = node._features["chunk_server"]

            def chunk(msg, node=node, real=server._chunk):
                served.append((node.node_id, msg["index"]))
                return real(msg)

            server._chunk = chunk
        return served

    def all_events(self, node, transfer_id, timeout=30) -> list:
        """Every event of a transfer, up to its end."""
        events = []

        def ended():
            while not node.events.empty():
                event = node.events.get_nowait()
                if event.data.get("transfer_id") == transfer_id:
                    events.append(event)
            return events and events[-1].kind in (TRANSFER_DONE, TRANSFER_FAILED)

        wait_until(ended, timeout, "the download to end")
        return events

    def downloads(self, node) -> list[str]:
        folder = node.data_dir / "downloads"
        return sorted(p.name for p in folder.iterdir()) if folder.exists() else []

    def assertFails(self, node, file_id, reason, timeout=20):
        event = self.result(node, node.download(file_id), timeout)
        self.assertEqual(event.kind, TRANSFER_FAILED, event.data)
        self.assertRegex(event.data["reason"], reason)
        self.assertEqual(self.downloads(node), [], "a failed download left a file behind")
        wait_until(lambda: not node._raw_socks, 2, "data connection closed")
