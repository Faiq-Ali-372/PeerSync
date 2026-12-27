"""Gate G2: node core (DEVELOPMENT_PLAN.md §4, §5, §10 P2). Real TCP on 127.0.0.1.

Most tests create a plain Node without features, so they check the core on its own.
"""

import dataclasses
import queue
import random
import socket
import threading
import time
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor
from tempfile import TemporaryDirectory
from unittest import mock

from peersync import protocol
from peersync.config import Settings
from peersync.connection import Connection
from peersync.events import PEER_JOINED, PEER_LEFT, Event
from peersync.node import Node
from peersync.protocol import (BROADCAST, ERROR, HELLO, MAX_NAME_CHARS, PRIVATE, ConnectionClosed, make_msg, recv_frame,
                               send_frame)
from tests.helpers import FAST, ThreadLeakCheck, count_open_sockets, local_cluster, no_threads, set_handler, wait_until


def hello(**changes) -> dict:
    fields = dict(node_id=uuid.uuid4().hex, name="raw", listen_port=5000, kind="control", version=1)
    fields.update(changes)
    return make_msg(HELLO, **fields)


def drain(node) -> list[Event]:
    out = []
    while True:
        try:
            out.append(node.events.get_nowait())
        except queue.Empty:
            return out


class NodeTestCase(unittest.TestCase):

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = tmp.name
        # Entered before any node starts, so it is checked after every node has stopped.
        self.enterContext(ThreadLeakCheck()) if hasattr(self, "enterContext") else self._enter_leak_check()

    def _enter_leak_check(self):                # Python 3.10 has no enterContext
        check = ThreadLeakCheck()
        check.__enter__()
        self.addCleanup(check.__exit__, None, None, None)

    def node(self, name="A", port=0, settings=FAST):
        node = Node(name, port, self.tmp, host="127.0.0.1", settings=settings)
        self.addCleanup(node.stop)
        node.start()
        return node

    def raw(self, node) -> socket.socket:
        """A plain socket to the node, to send whatever we like."""
        sock = socket.create_connection(("127.0.0.1", node.port), timeout=5)
        self.addCleanup(sock.close)
        return sock

    def raw_peer(self, node) -> tuple[socket.socket, str]:
        """A raw socket that has completed a correct handshake."""
        sock, msg = self.raw(node), hello()
        send_frame(sock, msg)
        self.assertEqual(recv_frame(sock)[0]["type"], HELLO)
        wait_until(lambda: msg["node_id"] in [p.node_id for p in node.peers()], 2, "raw peer in table")
        return sock, msg["node_id"]

    def assertClosed(self, sock, msg="connection should be closed"):
        with self.assertRaises((ConnectionClosed, ConnectionError), msg=msg):
            recv_frame(sock)

    def assertAccepts(self, node, name="normal"):
        """A normal peer can still join."""
        other = self.node(name)
        other.connect("127.0.0.1", node.port)
        wait_until(lambda: other.node_id in [p.node_id for p in node.peers()], 2, "normal peer joins")
        return other


class TestHandshake(NodeTestCase):

    def test_handshake(self):
        """G2.1: both sides list each other with the listening port and emit peer_joined."""
        a, b = self.node("A"), self.node("B")
        b.connect("127.0.0.1", a.port)
        wait_until(lambda: a.peers(), 2, "A sees B")
        for me, other in ((a, b), (b, a)):
            with self.subTest(me.name):
                (p,) = me.peers()
                self.assertEqual((p.node_id, p.name, p.host, p.port, p.reachable),
                                 (other.node_id, other.name, "127.0.0.1", other.port, True))
                (event,) = drain(me)
                self.assertEqual((event.kind, event.data), (PEER_JOINED, {
                    "node_id": other.node_id, "name": other.name, "host": "127.0.0.1", "port": other.port}))
        a.peers()[0].name = "changed"
        self.assertEqual(a.peers()[0].name, "B", "peers() must return copies")

    def test_second_connection_refused(self):
        """G2.1: a second connection from the same peer, or from itself, is refused; the first stays."""
        a, b = self.node("A"), self.node("B")
        b.connect("127.0.0.1", a.port)
        wait_until(lambda: a.peers(), 2, "A sees B")
        for source, target in ((b, a), (a, b), (a, a)):
            with self.subTest(f"{source.name}->{target.name}"), self.assertRaises(ConnectionError):
                source.connect("127.0.0.1", target.port)
        wait_until(lambda: count_open_sockets(a) == 2 and count_open_sockets(b) == 2, 2, "extra sockets closed")
        self.assertEqual((len(a.peers()), len(b.peers())), (1, 1))
        for node in (a, b):
            self.assertEqual([e.kind for e in drain(node)], [PEER_JOINED], "a refused connection must not emit events")

    def test_first_frame_not_hello(self):
        """G2.2: a first frame that isn't HELLO is logged and closed; a normal peer still joins."""
        a = self.node()
        sock = self.raw(a)
        with self.assertLogs("peersync.node", "WARNING") as logs:
            send_frame(sock, make_msg(BROADCAST, text="hi"))
            self.assertClosed(sock)
        self.assertIn("HELLO", logs.output[0])
        self.assertEqual(a.peers(), [])
        self.assertAccepts(a)

    def test_garbage_bytes(self):
        """G2.3: 10 KB of random bytes closes only that connection, before and after a handshake."""
        a = self.node()
        friend = self.assertAccepts(a, "friend")
        for seed in range(5):
            garbage = random.Random(seed).randbytes(10_000)
            joined, _ = self.raw_peer(a)
            for sock in (self.raw(a), joined):
                with self.subTest(seed=seed), self.assertLogs("peersync", "WARNING"):
                    try:
                        sock.sendall(garbage)
                    except ConnectionError:
                        pass                    # the node may close while we are still sending
                    self.assertClosed(sock)
        wait_until(lambda: [p.node_id for p in a.peers()] == [friend.node_id], 2, "only the friend is left")
        self.assertAccepts(a)

    def test_silent_client(self):
        """G2.4: a silent client is closed after HANDSHAKE_TIMEOUT_S and doesn't block others."""
        a = self.node()
        t0 = time.monotonic()
        silent = self.raw(a)
        self.assertAccepts(a)
        self.assertLess(time.monotonic() - t0, 0.5, "the silent client delayed a normal peer")
        with self.assertLogs("peersync.node", "WARNING"):
            self.assertClosed(silent)
        self.assertAlmostEqual(time.monotonic() - t0, FAST.HANDSHAKE_TIMEOUT_S, delta=0.5)

    def test_dripping_client(self):
        """G2.4: a client that sends one byte at a time can't extend the handshake timeout."""
        a = self.node()
        sock, frame = self.raw(a), protocol.encode_frame(hello())
        t0 = time.monotonic()
        with self.assertLogs("peersync.node", "WARNING"), self.assertRaises(OSError):
            for i in range(len(frame)):
                sock.sendall(frame[i:i + 1])
                time.sleep(0.05)                # the attack itself, not waiting for a result
        self.assertAlmostEqual(time.monotonic() - t0, FAST.HANDSHAKE_TIMEOUT_S, delta=0.5)
        self.assertEqual(a.peers(), [])

    def test_no_thread_for_a_connection(self):
        """G2.4: when no thread can be started, only that connection is lost; the listener goes on."""
        a = self.node()
        with self.assertLogs("peersync", "ERROR"), no_threads("handshake-") as refused:
            sock = self.raw(a)
            self.assertEqual(sock.recv(1), b"", "the connection must be closed")
        self.assertEqual(len(refused), 1)
        with self.assertLogs("peersync", "ERROR"), no_threads("reader-") as refused:
            sock, msg = self.raw(a), hello()
            send_frame(sock, msg)
            self.assertEqual(recv_frame(sock)[0]["type"], HELLO)
            self.assertEqual(sock.recv(1), b"", "a peer nobody listens to must not stay connected")
        self.assertEqual(len(refused), 1)
        wait_until(lambda: count_open_sockets(a) == 1 and not a.peers(), 2, "only the listener is left")
        self.assertEqual([e.kind for e in drain(a)], [PEER_JOINED, PEER_LEFT])
        self.raw_peer(a)

    def test_bad_hello(self):
        """G2.5: a wrong version or invalid HELLO field gets ERROR, then the connection closes."""
        a = self.node()
        cases = [dict(version=99), dict(version="1"), dict(version=None), dict(version=True),
                 dict(node_id="xyz"), dict(node_id=5), dict(name=""), dict(name=None),
                 dict(listen_port=0), dict(listen_port=70000), dict(listen_port="80"),
                 dict(kind="other"), dict(kind=["data"]), dict(kind="data")]     # no chunk server yet
        for change in cases:
            with self.subTest(change), self.assertLogs("peersync.node", "WARNING"):
                sock = self.raw(a)
                send_frame(sock, hello(**change))
                self.assertEqual(recv_frame(sock)[0]["type"], ERROR)
                self.assertClosed(sock)
        self.assertEqual(a.peers(), [])


class TestDispatch(NodeTestCase):

    def test_long_names(self):
        """G2.15: names may have 255 characters, not more, and 100 of the longest fit in one PEER_LIST."""
        longest = "\U0001f600" * MAX_NAME_CHARS             # 4 bytes each
        a = self.node(longest)
        sock = self.raw(a)
        send_frame(sock, hello(name=longest))
        self.assertEqual(recv_frame(sock)[0]["name"], longest)
        wait_until(lambda: [p.name for p in a.peers()] == [longest], 2, "joined with the longest name")
        sock = self.raw(a)
        send_frame(sock, hello(name=longest + "x"))
        reply, _ = recv_frame(sock)
        self.assertEqual((reply["type"], reply["reason"]), (ERROR, "invalid name"))
        for wrong in ("", longest + "x"):
            with self.assertRaisesRegex(ValueError, "name"):
                Node(wrong, 0, self.tmp)
        entry = {"node_id": "f" * 32, "name": longest, "host": "255.255.255.255", "port": 65535}
        protocol.encode_frame(make_msg(protocol.PEER_LIST, peers=[entry] * Settings().MAX_PEERS))

    def test_handler_crash(self):
        """G2.6: a handler that raises once doesn't stop the next 100 frames."""
        a, seen = self.node(), []

        def handler(conn, msg, payload):
            seen.append(msg["n"])
            if len(seen) == 1:
                raise RuntimeError("deliberate handler crash")

        a.register_handler(BROADCAST, handler)
        sock, _ = self.raw_peer(a)
        with self.assertLogs("peersync.node", "ERROR") as logs:
            for n in range(101):
                send_frame(sock, make_msg(BROADCAST, n=n))
            wait_until(lambda: len(seen) >= 101, 5, "101 frames")
        self.assertEqual(seen, list(range(101)))
        self.assertIn("deliberate handler crash", "".join(logs.output))

    def test_unknown_type(self):
        """G2.7: an unknown type is logged and ignored; the connection keeps working."""
        a, seen = self.node(), []
        a.register_handler(BROADCAST, lambda conn, msg, payload: seen.append((conn.peer_id, bytes(payload))))
        sock, peer_id = self.raw_peer(a)
        with self.assertLogs("peersync.node", "WARNING") as logs:
            send_frame(sock, {"type": "FROM_THE_FUTURE"})
            send_frame(sock, make_msg(BROADCAST), b"data")
            wait_until(lambda: seen, 2, "the next frame")
        self.assertIn("FROM_THE_FUTURE", logs.output[0])
        self.assertEqual(seen, [(peer_id, b"data")])

    def test_duplicate_handler(self):
        """G2.8: a second handler for a type, or an unknown type or role, raises ValueError."""
        a = self.node()
        a.register_handler(BROADCAST, print)
        for bad in (BROADCAST, "NOPE"):
            with self.subTest(bad), self.assertRaises(ValueError):
                a.register_handler(bad, print)
        b = Node("B", 0, self.tmp)
        b.attach("messaging", object())
        for role in ("messaging", "nope"):
            with self.subTest(role), self.assertRaises(ValueError):
                b.attach(role, object())

    def test_features(self):
        """G2.14: unbuilt methods raise NotImplementedError; an attached feature gets the call."""
        a = self.node()
        for call in (lambda: a.send_broadcast("x"), lambda: a.send_private("id", "x"),
                     lambda: a.share_file("f"), a.shared_files, a.remote_files,
                     lambda: a.download("id"), a.transfers):
            with self.assertRaises(NotImplementedError):
                call()

        calls = []

        class Fake:
            def start(self): calls.append("start")
            def stop(self): calls.append("stop")
            def send_private(self, node_id, text): return f"{node_id}:{text}"
            def handle_data_connection(self, sock, msg): calls.append(msg["kind"])

        b = Node("B", 0, self.tmp, host="127.0.0.1", settings=FAST)
        self.addCleanup(b.stop)
        b.attach("messaging", Fake())
        b.attach("chunk_server", Fake())
        b.start()
        self.assertEqual(b.send_private("id", "hi"), "id:hi")
        sock = self.raw(b)
        send_frame(sock, hello(kind="data"))
        self.assertClosed(sock, "closed after the chunk server returns")
        self.assertEqual(b.peers(), [], "a data connection is not a peer")
        b.stop()
        self.assertEqual(calls, ["start", "start", "data", "stop", "stop"])


class TestConcurrency(NodeTestCase):

    def test_many_peers_at_once(self):
        """G2.9: 20 nodes connect to one hub at the same moment: exactly 20 peers, 5 times."""
        for round_no in range(5):
            hub = self.node("hub")
            others = [self.node(f"n{i}") for i in range(20)]
            start = threading.Barrier(20)

            def join(node):
                start.wait(5)
                node.connect("127.0.0.1", hub.port)

            with self.subTest(round=round_no), ThreadPoolExecutor(20) as pool:
                list(pool.map(join, others, timeout=10))
                wait_until(lambda: len(hub.peers()) == 20, 5, "20 peers")
                self.assertEqual({p.node_id for p in hub.peers()}, {n.node_id for n in others})
                self.assertEqual(sorted(e.data["node_id"] for e in drain(hub) if e.kind == PEER_JOINED),
                                 sorted(n.node_id for n in others))
                wait_until(lambda: count_open_sockets(hub) == 21, 2, "1 listener + 20 connections")
            for node in [hub, *others]:
                node.stop()

    def test_same_peer_twice_at_once(self):
        """G2.9: 10 simultaneous connections claiming the same node_id: exactly one is accepted."""
        for round_no in range(10):
            a, same_id, start = self.node(), uuid.uuid4().hex, threading.Barrier(10)
            socks = [self.raw(a) for _ in range(10)]

            def attempt(sock):
                start.wait(5)
                send_frame(sock, hello(node_id=same_id))
                return recv_frame(sock)[0]["type"]

            with self.subTest(round=round_no), ThreadPoolExecutor(10) as pool:
                self.assertEqual(sorted(pool.map(attempt, socks, timeout=10)), [ERROR] * 9 + [HELLO])
            a.stop()

    def test_concurrent_sends(self):
        """G2.10: 10 threads x 200 send_to calls: 2,000 intact frames, each thread's in order."""
        with local_cluster(2, self.tmp) as (a, b):
            seen, bad = {t: [] for t in range(10)}, []

            def handler(conn, msg, payload):
                if payload != bytes([msg["t"]]) * msg["size"]:
                    bad.append(msg)
                seen[msg["t"]].append(msg["n"])

            set_handler(b, PRIVATE, handler)

            def sender(t):
                rng = random.Random(t)
                for n in range(200):
                    size = rng.randint(0, 20_000)
                    a.send_to(b.node_id, make_msg(PRIVATE, t=t, n=n, size=size), bytes([t]) * size)

            with ThreadPoolExecutor(10) as pool:
                list(pool.map(sender, range(10), timeout=30))
            wait_until(lambda: sum(map(len, seen.values())) >= 2000, 10, "2,000 frames")
            self.assertEqual(bad, [])
            self.assertEqual(seen, {t: list(range(200)) for t in range(10)})

    def test_frames_never_mix(self):
        """G2.10: frames stay whole even if the OS sends each one in small pieces.

        Windows usually accepts a whole frame at once, which would hide a missing send lock.
        """
        class PieceSocket:
            def __init__(self, sock): self.sock = sock
            def __getattr__(self, name): return getattr(self.sock, name)

            def sendall(self, data):
                for i in range(0, len(data), 500):
                    self.sock.sendall(data[i:i + 500])
                    time.sleep(0)               # let another thread run between two pieces

        left, right = socket.socketpair()
        self.addCleanup(right.close)
        right.settimeout(5)
        conn = Connection(PieceSocket(left), "control", "peer", lambda *a: None, lambda c: None)
        self.addCleanup(conn.close)
        with ThreadPoolExecutor(5) as pool:
            jobs = [pool.submit(lambda t=t: [conn.send(make_msg(PRIVATE, t=t, n=n), bytes([t]) * 3000)
                                             for n in range(20)]) for t in range(5)]
            try:
                got = []
                for _ in range(100):
                    msg, payload = recv_frame(right)
                    self.assertEqual(payload, bytes([msg["t"]]) * 3000)
                    got.append((msg["t"], msg["n"]))
            finally:
                right.close()                   # releases the senders if the check failed
            for job in jobs:
                job.result(5)
        self.assertEqual(sorted(got), [(t, n) for t in range(5) for n in range(20)])

    def test_broadcast(self):
        """G2.10: broadcast reaches every peer once, even when one of them has just died."""
        with local_cluster(4, self.tmp) as nodes:
            seen = queue.Queue()
            for i, node in enumerate(nodes[1:]):
                set_handler(node, BROADCAST, lambda conn, msg, payload, i=i: seen.put(i))
            dead, _ = self.raw_peer(nodes[0])
            dead.close()
            nodes[0].broadcast(make_msg(BROADCAST))
            self.assertEqual(sorted(seen.get(timeout=2) for _ in range(3)), [0, 1, 2])
            self.assertTrue(seen.empty())


class TestShutdown(NodeTestCase):

    def test_send_to_missing_peer(self):
        """G2.11: sending to an unknown or vanished peer raises ConnectionError and removes it."""
        a = self.node()
        with self.assertRaisesRegex(ConnectionError, "not connected"):
            a.send_to("0" * 32, make_msg(PRIVATE))
        sock, peer_id = self.raw_peer(a)
        sock.close()

        def fails():
            try:
                a.send_to(peer_id, make_msg(PRIVATE))
            except ConnectionError:
                return True

        wait_until(fails, 2, "send_to raises")
        wait_until(lambda: not a.peers(), 2, "peer removed")
        self.assertEqual([e.kind for e in drain(a)], [PEER_JOINED, PEER_LEFT])

    def test_clean_shutdown(self):
        """G2.12: stop() with peers, a pending handshake and a peer that never reads ends within 2 s."""
        a, b = self.node("A"), self.node("B")
        b.connect("127.0.0.1", a.port)
        self.raw(a)                                     # handshake never finishes
        _, stuck_id = self.raw_peer(a)                  # this peer never reads

        def flood():
            try:
                while True:
                    a.send_to(stuck_id, make_msg(PRIVATE), bytes(1 << 20))
            except ConnectionError:
                pass

        sender = threading.Thread(target=flood, name="flood", daemon=True)
        sender.start()
        with a.peers_lock:
            conn = a._conns[stuck_id]
        wait_until(conn.send_lock.locked, 2, "sender is busy")
        progress = [0.0]

        def blocked():                                  # the lock has been held for 0.3 s without a break
            if not conn.send_lock.locked():
                progress[0] = time.monotonic()
            return time.monotonic() - progress[0] > 0.3

        progress[0] = time.monotonic()
        wait_until(blocked, 5, "sender is blocked in send")
        t0 = time.monotonic()
        a.stop()
        self.assertLess(time.monotonic() - t0, 2)
        sender.join(2)
        self.assertFalse(sender.is_alive(), "a blocked sender was not released")
        self.assertEqual(count_open_sockets(a), 0)
        a.stop()
        wait_until(lambda: not b.peers(), 2, "B notices")
        with self.assertRaises(OSError):
            b.connect("127.0.0.1", a.port)
        with self.assertRaises(RuntimeError):
            a.start()

    def test_start_and_stop_at_once(self):
        """G2.12: start() racing with stop() or another start() never leaves a listener open."""
        for round_no in range(50):
            node, start = Node("A", 0, self.tmp, host="127.0.0.1", settings=FAST), threading.Barrier(3)

            def run(method):
                start.wait(5)
                try:
                    method()
                    return "ok"
                except RuntimeError:
                    return "refused"

            with self.subTest(round=round_no), ThreadPoolExecutor(3) as pool:
                jobs = [pool.submit(run, m) for m in (node.start, node.start, node.stop)]
                results = [job.result(5) for job in jobs]
                self.assertLessEqual(results[:2].count("ok"), 1, "started twice")
                self.assertEqual((results[2], count_open_sockets(node)), ("ok", 0))
                self.assertEqual([t.name for t in node._threads if t.is_alive()], [])

    def test_start_twice(self):
        """G2.12: of two start() calls, at the same time or one after the other, only one works."""
        for round_no in range(30):
            node, start = Node("A", 0, self.tmp, host="127.0.0.1", settings=FAST), threading.Barrier(2)
            self.addCleanup(node.stop)

            def run():
                start.wait(5)
                try:
                    node.start()
                    return True
                except RuntimeError:
                    return False

            with self.subTest(round=round_no), ThreadPoolExecutor(2) as pool:
                self.assertEqual(sorted(job.result(5) for job in [pool.submit(run), pool.submit(run)]), [False, True])
                with self.assertRaises(RuntimeError):
                    node.start()
            node.stop()

    def test_stop_waits_for_threads(self):
        """G2.12: stop() waits for every spawned thread, also one started while it is stopping."""
        a, finished = self.node(), []

        def late():
            time.sleep(0.2)                         # work that takes a moment
            finished.append("late")

        def first():
            a.stopping.wait(5)
            time.sleep(0.2)
            a.spawn(late, "late")
            finished.append("first")

        a.spawn(first, "first")
        a.stop()
        self.assertEqual(finished, ["first", "late"])

    def test_stop_just_after_join(self):
        """G2.12: a peer whose reader is about to start still gets a graceful goodbye."""
        a, real_start = self.node(), Connection.start

        def late_start(conn):
            a.stopping.wait(5)
            time.sleep(0.2)                         # stop() reaches this peer first
            real_start(conn)

        with mock.patch.object(Connection, "start", late_start):
            sock, _ = self.raw_peer(a)
            with ThreadPoolExecutor(1) as pool:
                job = pool.submit(a.stop)
                self.assertEqual(recv_frame(sock)[0]["type"], protocol.BYE)
                self.assertClosed(sock)             # the node has finished sending...
                wait_until(lambda: any(c.reader for c in a._open), 2, "reader started although stopping")
                self.assertFalse(job.done(), "...but it still reads until we close too")
                sock.close()
                job.result(5)

    def test_stopped_while_binding(self):
        """G2.12: step by step, stop() runs while start() is opening the port: the port is released."""
        node, opened = Node("A", 0, self.tmp, host="127.0.0.1", settings=FAST), []

        class SlowSocket(socket.socket):
            def listen(self, *args):
                super().listen(*args)
                opened.append(self)
                node.stop()

        with mock.patch("peersync.node.socket.socket", SlowSocket), self.assertRaises(RuntimeError):
            node.start()
        self.assertEqual([s.fileno() for s in opened], [-1])

    def test_reader_visible_only_when_running(self):
        """G2.12: stop() can join any reader it sees: an unstarted thread is never visible."""
        left, right = socket.socketpair()
        self.addCleanup(right.close)
        conn = Connection(left, "control", "peer", lambda *a: None, lambda c: None)
        self.addCleanup(conn.close)
        visible, real_start = [], threading.Thread.start

        def start(thread):
            visible.append(conn.reader)
            real_start(thread)

        with mock.patch.object(threading.Thread, "start", start):
            conn.start()
        self.assertEqual(visible, [None])
        self.assertTrue(conn.reader.is_alive())

    def test_second_stop_waits(self):
        """G2.12: when two threads call stop(), neither returns before the node has stopped."""
        a = self.node()
        self.raw_peer(a)                            # never closes, so stopping takes LEAVE_WAIT_S
        start = threading.Barrier(2)

        def stop():
            start.wait(5)
            a.stop()
            return count_open_sockets(a), [t.name for t in a._threads if t.is_alive()]

        with ThreadPoolExecutor(2) as pool:
            jobs = [pool.submit(stop), pool.submit(stop)]
            self.assertEqual([job.result(5) for job in jobs], [(0, [])] * 2)

    def test_stop_from_handler(self):
        """G2.12: a handler may call stop() without waiting for its own thread."""
        a, took = self.node(), queue.Queue()

        def handler(conn, msg, payload):
            t0 = time.monotonic()
            a.stop()
            took.put(time.monotonic() - t0)

        a.register_handler(BROADCAST, handler)
        sock, _ = self.raw_peer(a)
        send_frame(sock, make_msg(BROADCAST))
        self.assertLess(took.get(timeout=5), 1)

    def test_stop_from_handler_during_stop(self):
        """G2.12: a handler calling stop() while another thread is stopping doesn't delay either."""
        a = self.node()

        def handler(conn, msg, payload):
            a.stopping.wait(5)
            a.stop()

        a.register_handler(BROADCAST, handler)
        sock, _ = self.raw_peer(a)
        send_frame(sock, make_msg(BROADCAST))
        with ThreadPoolExecutor(1) as pool:
            t0 = time.monotonic()
            job = pool.submit(a.stop)
            self.assertEqual(recv_frame(sock)[0]["type"], protocol.BYE)
            sock.close()                            # answers the goodbye at once
            job.result(10)
            self.assertLess(time.monotonic() - t0, 0.5)

    def test_stop_from_new_reader(self):
        """G2.12: step by step, a handler calls stop() before start() has stored its reader thread."""
        a, sock = self.node(), socket.socketpair()
        self.addCleanup(sock[1].close)
        handled, took, real_start = threading.Event(), [], threading.Thread.start

        def handler(conn, msg, payload):
            t0 = time.monotonic()
            a.stop()                            # the second stop(): it must not wait for this thread
            took.append(time.monotonic() - t0)
            handled.set()

        def start(thread):
            real_start(thread)
            if thread.name.startswith("reader-"):
                handled.wait(5)                 # the reader is already running, but start() hasn't returned

        conn = Connection(sock[0], "control", "f" * 32, handler, lambda conn: None)
        self.addCleanup(conn.close)
        a.stopping.set()                        # another thread is stopping the node
        a._open.add(conn)
        send_frame(sock[1], make_msg(BROADCAST))
        with mock.patch.object(threading.Thread, "start", start):
            conn.start()
        a.stopping.clear()                      # so that the cleanup really stops the node
        self.assertLess(took[0], 0.5)

    def test_quit_with_default_settings(self):
        """G2.12: with the normal settings too, a peer that never answers can't delay stop() past 2 s."""
        a = self.node(settings=Settings())
        self.raw_peer(a)
        t0 = time.monotonic()
        a.stop()
        self.assertLess(time.monotonic() - t0, 2)

    def test_stop_ends_pending_handshakes(self):
        """G2.12: stop() closes a pending handshake at once instead of waiting for its timeout."""
        a = self.node(settings=dataclasses.replace(FAST, HANDSHAKE_TIMEOUT_S=5))
        silent = self.raw(a)
        wait_until(lambda: count_open_sockets(a) == 2, 2, "handshake is pending")
        t0 = time.monotonic()
        a.stop()
        self.assertClosed(silent)
        self.assertLess(time.monotonic() - t0, 2)

    def test_no_join_after_stop(self):
        """G2.12: a handshake that completes just after stop() doesn't add a peer."""
        a = self.node()
        a.stop()
        server = socket.create_server(("127.0.0.1", 0))
        self.addCleanup(server.close)
        sock = socket.create_connection(server.getsockname(), timeout=5)
        self.addCleanup(sock.close)
        with self.assertRaisesRegex(Exception, "stopping"):
            a._adopt(sock, hello(), inbound=True)   # the exact moment a real race could reach
        self.assertEqual((a.peers(), drain(a), count_open_sockets(a)), ([], [], 0))

    def test_stop_while_peers_join(self):
        """G2.12: stopping while 10 peers are joining leaves no peer, socket or thread behind."""
        for round_no in range(10):
            hub = self.node("hub")
            others = [self.node(f"n{i}") for i in range(10)]
            start = threading.Barrier(11)

            def join(node):
                start.wait(5)
                try:
                    node.connect("127.0.0.1", hub.port)
                except OSError:
                    pass                                # refused because the hub is stopping

            with self.subTest(round=round_no), ThreadPoolExecutor(10) as pool:
                jobs = [pool.submit(join, n) for n in others]
                start.wait(5)
                time.sleep(round_no * 0.001)            # stop at a different moment each round
                hub.stop()
                for job in jobs:
                    job.result(10)
                self.assertEqual((hub.peers(), count_open_sockets(hub)), ([], 0))
                self.assertEqual([t.name for t in hub._threads if t.is_alive()], [], "stop() left a thread")
                wait_until(lambda: not any(n.peers() for n in others), 2, "the others notice")
            for node in others:
                node.stop()

    def test_port_released(self):
        """G2.13: a port can't be bound twice, and is free again straight after stop()."""
        a = self.node("A")
        self.assertAccepts(a)
        second = Node("second", a.port, self.tmp, host="127.0.0.1", settings=FAST)
        with self.assertRaises(OSError):
            second.start()
        second.stop()
        a.stop()
        again = self.node("again", port=a.port)
        self.assertEqual(again.port, a.port)
        self.assertAccepts(again, "normal2")


if __name__ == "__main__":
    unittest.main()
