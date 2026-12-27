"""Gate G3: discovery and liveness (DEVELOPMENT_PLAN.md §4, §10 P3). Real TCP on 127.0.0.1."""

import dataclasses
import json
import queue
import socket
import threading
import time
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory

from peersync.app import build_node
from peersync.connection import close_socket
from peersync.discovery import real_host
from peersync.events import FILE_AVAILABLE, PEER_JOINED, PEER_LEFT, PEER_STATUS
from peersync.protocol import (BROADCAST, BYE, ERROR, HELLO, PEER_LIST, PING, PONG, PRIVATE, ConnectionClosed, make_msg,
                               recv_frame, send_frame)
from peersync.test_hooks import TestHooks
from tests.helpers import (FAST, ThreadLeakCheck, count_open_sockets, is_mesh, local_cluster, no_threads, set_handler, slow,
                           wait_until)

SMALLEST, LARGEST = "0" * 32, "f" * 32      # node IDs that always win or lose the tie-break


def drain(node) -> list:
    out = []
    while True:
        try:
            out.append(node.events.get_nowait())
        except queue.Empty:
            return out


def kinds(node) -> list[str]:
    return [e.kind for e in drain(node)]


def ids(node) -> set[str]:
    return {p.node_id for p in node.peers()}


class DiscoveryTestCase(unittest.TestCase):

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = tmp.name
        check = ThreadLeakCheck()           # entered first, so it checks after every node has stopped
        check.__enter__()
        self.addCleanup(check.__exit__, None, None, None)

    def node(self, name="A", port=0, settings=FAST, hooks=None):
        node = build_node(name, port, self.tmp, host="127.0.0.1", settings=settings, test_hooks=hooks)
        self.addCleanup(node.stop)
        node.start()
        return node

    def listener(self) -> socket.socket:
        server = socket.create_server(("127.0.0.1", 0))
        server.settimeout(5)
        self.addCleanup(server.close)
        return server

    def raw_dial(self, node, node_id, listen_port) -> socket.socket:
        """A hand-driven peer connects to the node and completes the handshake."""
        sock = socket.create_connection(("127.0.0.1", node.port), timeout=5)
        self.addCleanup(sock.close)
        send_frame(sock, self.hello(node_id, listen_port))
        self.assertEqual(recv_frame(sock)[0]["type"], HELLO)
        return sock

    def raw_accept(self, node, node_id, server) -> socket.socket:
        """The node connects to a hand-driven peer."""
        port = server.getsockname()[1]
        with ThreadPoolExecutor(1) as pool:
            job = pool.submit(node._dial, "127.0.0.1", port)    # connect() would refuse a known address
            sock, _ = server.accept()
            sock.settimeout(5)
            self.addCleanup(sock.close)
            self.assertEqual(recv_frame(sock)[0]["type"], HELLO)
            send_frame(sock, self.hello(node_id, port))
            job.result(5)
        return sock

    def hello(self, node_id, listen_port):
        return make_msg(HELLO, node_id=node_id, name="raw", listen_port=listen_port, kind="control", version=1)

    def read_until_closed(self, sock):
        frames = []
        try:
            while True:
                frames.append(recv_frame(sock)[0]["type"])
        except (ConnectionClosed, ConnectionError):
            return frames


class TestMesh(DiscoveryTestCase):

    def test_chain(self):
        """G3.1: 6 nodes, each connecting only to the previous one, form a full mesh within 3 s."""
        nodes = [self.node(f"n{i}") for i in range(6)]
        t0 = time.monotonic()
        for before, node in zip(nodes, nodes[1:]):
            node.connect("127.0.0.1", before.port)
        wait_until(lambda: is_mesh(nodes), 3 - (time.monotonic() - t0), "full mesh")

    def test_chain_all_at_once(self):
        """G3.1: the same chain with every connect() at the same moment, 5 times."""
        for round_no in range(5):
            nodes = [self.node(f"n{i}") for i in range(6)]
            start = threading.Barrier(5)

            def join(i):
                start.wait(5)
                nodes[i].connect("127.0.0.1", nodes[i - 1].port)

            with self.subTest(round=round_no), ThreadPoolExecutor(5) as pool:
                list(pool.map(join, range(1, 6), timeout=10))
                wait_until(lambda: is_mesh(nodes), 3, "full mesh")
            for node in nodes:
                node.stop()

    def test_two_groups_merge(self):
        """G3.1: two separate groups become one mesh when any two of their nodes connect."""
        with local_cluster(3, self.tmp) as left, local_cluster(3, self.tmp) as right:
            right[2].connect("127.0.0.1", left[1].port)
            wait_until(lambda: is_mesh(left + right), 3, "one mesh of 6")

    def test_everyone_at_once(self):
        """G3.2: 9 nodes join one bootstrap at the same moment: exactly 9 connections each, 5 times."""
        for round_no in range(5):
            nodes = [self.node(f"n{i}") for i in range(10)]
            start = threading.Barrier(9)

            def join(node):
                start.wait(5)
                node.connect("127.0.0.1", nodes[0].port)

            with self.subTest(round=round_no), ThreadPoolExecutor(9) as pool:
                list(pool.map(join, nodes[1:], timeout=10))
                wait_until(lambda: is_mesh(nodes), 5, "mesh of 10, 9 connections each")
                for node in nodes:
                    self.assertEqual(sorted(kinds(node)), [PEER_JOINED] * 9)
            for node in nodes:
                node.stop()

    def test_bootstrap_dies(self):
        """G3.10: when the bootstrap node stops, the others stay fully connected."""
        with local_cluster(5, self.tmp) as nodes:
            for node in nodes:
                drain(node)
            nodes[0].stop()
            rest = nodes[1:]
            wait_until(lambda: is_mesh(rest), 2, "mesh of the remaining 4")
            for node in rest:
                left = [e.data["node_id"] for e in drain(node) if e.kind == PEER_LEFT]
                self.assertEqual(left, [nodes[0].node_id])
            seen = queue.Queue()
            for node in rest[1:]:
                set_handler(node, BROADCAST, lambda conn, msg, payload: seen.put(conn.peer_id))
            rest[0].broadcast(make_msg(BROADCAST))
            self.assertEqual([seen.get(timeout=2) for _ in range(3)], [rest[0].node_id] * 3)


class TestTieBreak(DiscoveryTestCase):

    def test_connect_to_each_other(self):
        """G3.3: A->B and B->A at the same instant, 50 times: one connection, agreed, no peer_left."""
        for round_no in range(50):
            a, b = self.node("A"), self.node("B")
            start = threading.Barrier(2)

            def join(me, other):
                start.wait(5)
                try:
                    me.connect("127.0.0.1", other.port)
                except ConnectionError as e:
                    # Allowed only if the other side's connection was already complete.
                    self.assertIn("already", str(e))

            with self.subTest(round=round_no), ThreadPoolExecutor(2) as pool:
                jobs = [pool.submit(join, a, b), pool.submit(join, b, a)]
                for job in jobs:
                    job.result(5)
                wait_until(lambda: is_mesh([a, b]), 3, "exactly one connection")
                self.assertEqual(a._conns[b.node_id].opened_by, b._conns[a.node_id].opened_by)
                self.assertEqual((kinds(a), kinds(b)), ([PEER_JOINED], [PEER_JOINED]))
            a.stop()
            b.stop()

    def test_replaced_by_smaller_id(self):
        """G3.3: step by step, the peer has the smaller ID: its connection wins; the peer ends the other."""
        a, server, seen = self.node(), self.listener(), queue.Queue()
        set_handler(a, PRIVATE, lambda conn, msg, payload: seen.put(msg["n"]))
        loser = self.raw_accept(a, SMALLEST, server)
        winner = self.raw_dial(a, SMALLEST, server.getsockname()[1])
        wait_until(lambda: a._conns[SMALLEST].opened_by == SMALLEST, 2, "the new connection takes over")
        loser.settimeout(0.3)                   # nothing more, not even the end of the stream
        with self.assertRaises(TimeoutError, msg="only the smaller ID may end the duplicate"):
            while True:
                recv_frame(loser)
        loser.settimeout(5)
        send_frame(loser, make_msg(PRIVATE, n=1))
        self.assertEqual(seen.get(timeout=2), 1, "a frame still on its way was lost")
        a.send_to(SMALLEST, make_msg(BROADCAST))
        while recv_frame(winner)[0]["type"] != BROADCAST:
            pass
        loser.shutdown(socket.SHUT_WR)
        self.read_until_closed(loser)
        wait_until(lambda: count_open_sockets(a) == 2, 2, "duplicate closed")
        self.assertEqual((ids(a), kinds(a)), ({SMALLEST}, [PEER_JOINED]))

    def test_replaces_larger_id(self):
        """G3.3: step by step, the node has the smaller ID: it ends the duplicate without losing frames."""
        a, server, seen = self.node(), self.listener(), queue.Queue()
        set_handler(a, PRIVATE, lambda conn, msg, payload: seen.put(msg["n"]))
        loser = self.raw_dial(a, LARGEST, server.getsockname()[1])
        wait_until(lambda: ids(a) == {LARGEST}, 2, "joined")
        old = a._conns[LARGEST]
        self.raw_accept(a, LARGEST, server)
        self.assertEqual(a._conns[LARGEST].opened_by, a.node_id)
        self.assertIn(PEER_LIST, self.read_until_closed(loser))     # the node has finished sending
        with self.assertRaisesRegex(ConnectionError, "replaced"):
            old.send(make_msg(PRIVATE))
        a.send_to(LARGEST, make_msg(PRIVATE))
        send_frame(loser, make_msg(PRIVATE, n=2))
        self.assertEqual(seen.get(timeout=2), 2, "a frame still on its way was lost")
        loser.close()
        wait_until(lambda: count_open_sockets(a) == 2, 2, "duplicate closed")
        self.assertEqual((ids(a), kinds(a)), ({LARGEST}, [PEER_JOINED]))

    def test_late_duplicate_refused(self):
        """G3.3: the larger ID connects although the winning connection exists: HELLO, then closed."""
        a, server = self.node(), self.listener()
        self.raw_accept(a, LARGEST, server)
        extra = self.raw_dial(a, LARGEST, server.getsockname()[1])
        self.assertEqual(self.read_until_closed(extra), [])
        wait_until(lambda: count_open_sockets(a) == 2, 2, "duplicate closed")
        self.assertEqual((ids(a), kinds(a)), ({LARGEST}, [PEER_JOINED]))

    def test_old_connection_ends_first(self):
        """G3.3: no peer_left if the old connection ends while its replacement is being completed."""
        a, server = self.node(), self.listener()
        for completed in (True, False):
            with self.subTest(completed=completed):
                old = self.raw_accept(a, SMALLEST, server)
                a._claim(SMALLEST)              # the replacement's HELLO has arrived
                old.close()
                wait_until(lambda: SMALLEST not in a._conns, 2, "old connection gone")
                self.assertEqual((ids(a), kinds(a)), ({SMALLEST}, [PEER_JOINED]))
                a._release(SMALLEST)            # its handshake failed after all
                self.assertEqual((ids(a), kinds(a)), (set(), [PEER_LEFT]))

    def test_connect_to_self(self):
        """G3.4: connecting to yourself, directly or through a PEER_LIST, never makes a connection."""
        a = self.node()
        with self.assertRaisesRegex(ConnectionError, "myself"):
            a.connect("127.0.0.1", a.port)
        dialled = []
        a.connect = lambda host, port: dialled.append((host, port))
        peer = self.raw_dial(a, LARGEST, 5000)
        send_frame(peer, make_msg(PEER_LIST, peers=[
            {"node_id": a.node_id, "name": "A", "host": "127.0.0.1", "port": a.port},
            {"node_id": LARGEST, "name": "raw", "host": "127.0.0.1", "port": 5000},
            {"node_id": uuid.uuid4().hex, "name": "real", "host": "127.0.0.1", "port": 5001}]))
        wait_until(lambda: dialled, 2, "the real entry")
        self.assertEqual(dialled, [("127.0.0.1", 5001)])
        self.assertEqual((ids(a), count_open_sockets(a), kinds(a)), ({LARGEST}, 2, [PEER_JOINED]))


class TestLiveness(DiscoveryTestCase):

    def test_abrupt_crash(self):
        """G3.5: a node whose sockets close without BYE leaves with reason "error" within 1 s."""
        with local_cluster(4, self.tmp) as nodes:
            victim, rest = nodes[0], nodes[1:]
            for node in rest:
                drain(node)
            close_socket(victim._listener)
            with victim.peers_lock:
                conns = list(victim._open)
            for conn in conns:
                close_socket(conn.sock)
            wait_until(lambda: all(victim.node_id not in {p.node_id for p in node.peers()} for node in rest), 1,
                       "the others drop it")
            # A peer list that was still on its way can make one of them dial the dead address
            # once more. Windows needs 2 s to refuse that. It must fail without any effect.
            wait_until(lambda: is_mesh(rest), FAST.CONNECT_TIMEOUT_S, "the others are a full mesh again")
            wait_until(lambda: sum(t.name.startswith("listener") for t in threading.enumerate()) == len(rest), 1,
                       "the victim's accept loop ends instead of spinning on a closed socket")
            for node in rest:
                self.assertEqual([(e.kind, e.data["node_id"], e.data["reason"]) for e in drain(node)],
                                 [(PEER_LEFT, victim.node_id, "error")])

    def test_frozen_peer(self):
        """G3.6: a frozen peer is unreachable after PEER_TIMEOUT_S (±0.3 s), not earlier, and can recover."""
        hooks = TestHooks()
        with local_cluster(3, self.tmp, hooks={1: hooks}) as (a, frozen, c):
            drain(a)
            hooks.pause_pong = True
            t0 = time.monotonic()
            event = a.events.get(timeout=3)
            now = time.monotonic()
            self.assertEqual((event.kind, event.data["node_id"], event.data["reachable"]),
                             (PEER_STATUS, frozen.node_id, False))
            self.assertGreaterEqual(now - event.data["last_seen"], FAST.PEER_TIMEOUT_S, "too early")
            self.assertAlmostEqual(now - event.data["last_seen"], FAST.PEER_TIMEOUT_S, delta=0.3)
            self.assertAlmostEqual(now - t0, FAST.PEER_TIMEOUT_S, delta=0.3)
            self.assertEqual({p.node_id: p.reachable for p in a.peers()}, {frozen.node_id: False, c.node_id: True})
            self.assertEqual(count_open_sockets(a), 3, "the frozen peer's connection stays open")
            hooks.pause_pong = False
            event = a.events.get(timeout=2)
            self.assertEqual((event.kind, event.data["node_id"], event.data["reachable"]),
                             (PEER_STATUS, frozen.node_id, True))

    def test_timeout_reason(self):
        """G3.6: if a peer's connection breaks after it went silent, the reason is "timeout"."""
        a = self.node()
        peer = self.raw_dial(a, LARGEST, 5000)
        self.assertEqual([a.events.get(timeout=3).kind for _ in range(2)], [PEER_JOINED, PEER_STATUS])
        peer.close()
        self.assertEqual(a.events.get(timeout=2).data["reason"], "timeout")

    def test_blocked_send(self):
        """G3.6: a peer that stops reading blocks only its own sender, not the reader or the heartbeat."""
        a, seen = self.node(), queue.Queue()
        set_handler(a, BROADCAST, lambda conn, msg, payload: seen.put(msg["n"]))
        other = self.node("B")
        other.connect("127.0.0.1", a.port)
        stuck = self.raw_dial(a, LARGEST, 5000)
        wait_until(lambda: len(a.peers()) == 2 or None, 2, "both joined")

        def flood():
            try:
                while True:
                    a.send_to(LARGEST, make_msg(PRIVATE), bytes(1 << 20))
            except ConnectionError:
                pass

        with ThreadPoolExecutor(1) as pool:
            pool.submit(flood)
            wait_until(a._conns[LARGEST].send_lock.locked, 2, "the sender has started")
            for n in range(5):                  # the reader must answer PINGs without blocking
                wait_until(lambda: a._conns[LARGEST].send_lock.locked(), 2, "sender busy")
                send_frame(stuck, make_msg(PING))
                send_frame(stuck, make_msg(BROADCAST, n=n))
                self.assertEqual(seen.get(timeout=2), n)
            drain(a)
            event = a.events.get(timeout=3)
            self.assertEqual((event.kind, event.data["node_id"], event.data["reachable"]),
                             (PEER_STATUS, LARGEST, False))
            self.assertTrue(next(p for p in a.peers() if p.node_id == other.node_id).reachable)
            a.stop()                            # releases the blocked sender

    def test_pong(self):
        """G3.6: PING gets PONG with the PING's msg_id, and the node sends its own PINGs."""
        a = self.node()
        peer = self.raw_dial(a, LARGEST, 5000)
        pings, frames = [], []

        def exchange():
            # Several PINGs: a PONG is skipped if another frame is being sent at that moment.
            pings.append(make_msg(PING))
            send_frame(peer, pings[-1])
            frames.append(recv_frame(peer)[0])
            return {PING, PONG} <= {f["type"] for f in frames}

        wait_until(exchange, 3, "PING and PONG")
        replies = [f["reply_to"] for f in frames if f["type"] == PONG]
        self.assertEqual(len(set(replies)), len(replies), "a PING was answered twice")
        self.assertLessEqual(set(replies), {p["msg_id"] for p in pings})

    @slow
    def test_no_false_alarm(self):
        """G3.7: 2,000 chat frames per second for 3 s never make a peer look unreachable."""
        with local_cluster(3, self.tmp) as nodes:
            a, b, _ = nodes
            count = [0]

            def handler(conn, msg, payload):
                count[0] += 1

            set_handler(b, PRIVATE, handler)
            for node in nodes:
                drain(node)
            text, t0 = "x" * 200, time.monotonic()
            for i in range(6000):
                a.send_to(b.node_id, make_msg(PRIVATE, text=text))
                ahead = t0 + i / 2000 - time.monotonic()
                if ahead > 0.005:
                    time.sleep(ahead)           # pacing: this sets the rate
            self.assertLess(time.monotonic() - t0, 3.5, "the test didn't reach 2,000 frames per second")
            wait_until(lambda: count[0] == 6000, 3, "6,000 frames")
            for node in nodes:
                self.assertEqual(drain(node), [], f"{node.name} saw a false alarm")


class TestLeaving(DiscoveryTestCase):

    def test_clean_leave(self):
        """G3.8: stop() makes the others report "bye" within 0.5 s, and nobody reconnects."""
        with local_cluster(5, self.tmp) as nodes:
            for node in nodes:
                drain(node)
            leaver, rest = nodes[2], [n for n in nodes if n is not nodes[2]]
            t0 = time.monotonic()
            threading.Thread(target=leaver.stop, daemon=True).start()
            for node in rest:
                event = node.events.get(timeout=max(0.01, 0.5 - (time.monotonic() - t0)))
                self.assertEqual((event.kind, event.data["node_id"], event.data["reason"]),
                                 (PEER_LEFT, leaver.node_id, "bye"))
            leaver.stop()
            wait_until(lambda: leaver._listener.fileno() == -1, 2, "port released")
            with socket.create_server(("127.0.0.1", leaver.port)) as server:
                server.settimeout(1)
                with self.assertRaises(TimeoutError, msg="someone tried to reconnect"):
                    server.accept()
            self.assertTrue(is_mesh(rest))

    def test_outdated_list(self):
        """G3.8: a PEER_LIST that still names a peer that left doesn't cause a connection attempt."""
        with local_cluster(3, self.tmp) as (a, leaver, _):
            leaver.stop()
            wait_until(lambda: leaver.node_id not in ids(a), 2, "it has left")
            dialled = []
            a.connect = lambda host, port: dialled.append(port)
            peer = self.raw_dial(a, LARGEST, 5000)
            send_frame(peer, make_msg(PEER_LIST, peers=[
                {"node_id": leaver.node_id, "host": "127.0.0.1", "port": leaver.port},
                {"node_id": uuid.uuid4().hex, "host": "127.0.0.1", "port": 5001}]))
            wait_until(lambda: dialled and not a._features["discovery"]._dials, 2, "the other entry")
            self.assertEqual(dialled, [5001])

    def test_bye_under_load(self):
        """G3.8: the reason is still "bye" when the others are sending at full speed, 10 times."""
        for round_no in range(10):
            with self.subTest(round=round_no), local_cluster(3, self.tmp) as (leaver, b, c):
                set_handler(leaver, PRIVATE, lambda conn, msg, payload: None)
                for node in (b, c):
                    drain(node)

                def flood(node):
                    try:
                        while True:
                            node.send_to(leaver.node_id, make_msg(PRIVATE, text="x" * 500))
                    except ConnectionError:
                        pass

                with ThreadPoolExecutor(2) as pool:
                    pool.submit(flood, b)
                    pool.submit(flood, c)
                    wait_until(lambda: leaver.peers()[0].last_seen > 0, 1, "traffic")
                    leaver.stop()
                    for node in (b, c):
                        event = node.events.get(timeout=1)
                        self.assertEqual((event.kind, event.data["reason"]), (PEER_LEFT, "bye"))

    def test_rejoin_same_port(self):
        """G3.9: a node restarted on the same port with a new ID replaces its old entry."""
        with local_cluster(4, self.tmp) as nodes:
            old, rest = nodes[3], nodes[:3]
            old.stop()
            new = self.node("again", port=old.port)
            self.assertNotEqual(new.node_id, old.node_id)
            new.connect("127.0.0.1", rest[0].port)
            wait_until(lambda: is_mesh(rest + [new]), 3, "mesh with the new node, no ghost")

    def test_ghost_replaced(self):
        """G3.9: the old entry goes even if its connection never closed, as after a power cut."""
        a = self.node()
        self.raw_dial(a, SMALLEST, 5000)
        self.raw_dial(a, LARGEST, 5000)
        wait_until(lambda: ids(a) == {LARGEST}, 2, "only the new node")
        self.assertEqual([(e.kind, e.data["node_id"]) for e in drain(a)],
                         [(PEER_JOINED, SMALLEST), (PEER_JOINED, LARGEST), (PEER_LEFT, SMALLEST)])
        self.assertEqual(count_open_sockets(a), 2)


class TestReconnect(DiscoveryTestCase):
    QUICK = dataclasses.replace(FAST, RECONNECT_WAIT_S=0.1, RECONNECT_TRIES=4)

    def record_dials(self, node) -> list[tuple[float, tuple[str, int]]]:
        """From now on, every connect() is recorded with its time and fails."""
        dials = []

        def connect(host, port):
            dials.append((time.monotonic(), (host, port)))
            raise ConnectionError("nobody there")

        node.connect = connect
        return dials

    def threads(self) -> list[str]:
        return [t.name for t in threading.enumerate() if t.name.startswith("reconnect")]

    def test_connection_breaks(self):
        """G3.12: two live nodes find each other again after their connection broke, 5 times in a row."""
        with local_cluster(3, self.tmp, settings=self.QUICK) as nodes:
            (Path(self.tmp) / "f").write_bytes(b"data")
            a, b, _ = nodes
            file_id = a.share_file(Path(self.tmp) / "f")
            wait_until(lambda: b.remote_files(), 2, "announced")
            for round_no in range(5):
                for node in nodes:
                    drain(node)
                close_socket((a, b)[round_no % 2]._conns[(b, a)[round_no % 2].node_id].sock)
                seen = []

                def back():
                    seen.extend(drain(b))
                    return is_mesh(nodes) and FILE_AVAILABLE in [e.kind for e in seen]

                wait_until(back, 3, f"round {round_no}: a mesh again, and the file announced again")
                self.assertEqual([e.data["reason"] for e in seen if e.kind == PEER_LEFT][0], "error")
                self.assertEqual({e.data["node_id"] for e in seen if e.kind in (PEER_LEFT, PEER_JOINED)}, {a.node_id})
                self.assertEqual([(f.file_id, f.holders) for f in b.remote_files()], [(file_id, {a.node_id})])
            wait_until(lambda: not self.threads(), 3, "no attempt is left over")
            self.assertTrue(is_mesh(nodes))

    def test_gives_up(self):
        """G3.12: a peer that stays away is dialled RECONNECT_TRIES times, waiting twice as long each time."""
        a = self.node(settings=self.QUICK)
        peer = self.raw_dial(a, LARGEST, 5000)
        wait_until(lambda: ids(a) == {LARGEST}, 2, "joined")
        dials = self.record_dials(a)
        t0 = time.monotonic()
        peer.close()
        wait_until(lambda: len(dials) == 4, 3, "4 attempts")
        wait_until(lambda: not self.threads(), 1, "it gives up")
        self.assertEqual([address for _, address in dials], [("127.0.0.1", 5000)] * 4)
        for (at, _), expected in zip(dials, (0.1, 0.3, 0.7, 1.5)):
            self.assertAlmostEqual(at - t0, expected, delta=0.2)

    def test_no_reason_to_reconnect(self):
        """G3.12: nobody is dialled after a BYE, or when a restarted node took over the address."""
        a = self.node(settings=self.QUICK)
        dials = self.record_dials(a)
        peer = self.raw_dial(a, LARGEST, 5001)
        wait_until(lambda: ids(a) == {LARGEST}, 2, "joined")
        send_frame(peer, make_msg(BYE))
        wait_until(lambda: not ids(a), 2, "left")
        self.raw_dial(a, SMALLEST, 5000)
        wait_until(lambda: ids(a) == {SMALLEST}, 2, "joined")
        self.raw_dial(a, "1" * 32, 5000)        # the same address with a new ID
        wait_until(lambda: ids(a) == {"1" * 32}, 2, "the old entry is replaced")
        time.sleep(self.QUICK.RECONNECT_WAIT_S * 4)         # quiet: the first attempt would be after 1 wait
        self.assertEqual((dials, self.threads()), ([], []))

    def test_restarted_node_is_found(self):
        """G3.12: a node that crashed and starts again on its port is found by the others."""
        a, b = self.node("A", settings=self.QUICK), self.node("B", settings=self.QUICK)
        b.connect("127.0.0.1", a.port)
        port = a.port
        close_socket(a._listener)
        close_socket(a._conns[b.node_id].sock)
        a.connect = lambda host, port: None     # the crashed program doesn't dial
        a.stop()
        again = self.node("A", port=port, settings=self.QUICK)
        wait_until(lambda: ids(b) == {again.node_id}, 5, "B finds the restarted node")

    def test_stop_while_reconnecting(self):
        """G3.12: stop() doesn't wait for the next attempt."""
        a = self.node(settings=dataclasses.replace(FAST, RECONNECT_WAIT_S=60))
        peer = self.raw_dial(a, LARGEST, 5000)
        wait_until(lambda: ids(a) == {LARGEST}, 2, "joined")
        peer.close()
        wait_until(self.threads, 2, "waiting for the first attempt")
        t0 = time.monotonic()
        a.stop()
        self.assertLess(time.monotonic() - t0, 0.5)

    def test_old_connection_is_checked(self):
        """G3.12: a peer that dials although it is connected makes us check the old connection at once.

        After a network failure, one side can still believe in a connection that the other side has lost.
        """
        slow_ping = dataclasses.replace(FAST, PING_INTERVAL_S=30, PEER_TIMEOUT_S=90)
        for case in ("refused", "duplicate", "replaced"):
            with self.subTest(case):
                a, server = self.node(settings=slow_ping), self.listener()
                port = server.getsockname()[1]
                if case == "refused":
                    old = self.raw_dial(a, LARGEST, port)
                    wait_until(lambda: ids(a) == {LARGEST}, 2, "joined")
                    new = socket.create_connection(("127.0.0.1", a.port), timeout=5)
                    self.addCleanup(new.close)
                    send_frame(new, self.hello(LARGEST, port))
                    self.assertEqual(recv_frame(new)[0]["type"], ERROR)
                else:
                    node_id = LARGEST if case == "duplicate" else SMALLEST
                    old = self.raw_accept(a, node_id, server)
                    self.raw_dial(a, node_id, port)
                old.settimeout(2)
                while recv_frame(old)[0]["type"] != PING:
                    pass


class TestBadPeerList(DiscoveryTestCase):

    def test_bad_entries(self):
        """G3.11: bad entries are skipped one by one; the good entry among them is still used."""
        a, b = self.node("A"), self.node("B")
        good = {"node_id": b.node_id, "name": "B", "host": "127.0.0.1", "port": b.port}
        bad = [None, 5, "x", [], {}, {k: v for k, v in good.items() if k != "port"}]
        bad += [{**good, "port": p} for p in (0, 70000, -1, "80", True, None, 1.5)]
        bad += [{**good, "host": h} for h in (5, None, "", ["127.0.0.1"], "no such host", "0.0.0.0", "224.0.0.1")]
        bad += [{**good, "node_id": i} for i in (None, 5, "", "x" * 32, "../../etc")]
        dialled, connect = [], a.connect
        a.connect = lambda host, port: (dialled.append((host, port)), connect(host, port))
        peer = self.raw_dial(a, LARGEST, 5000)
        with self.assertLogs("peersync.discovery", "WARNING") as logs:
            for wrong in (None, "x", 5, {"a": 1}):
                send_frame(peer, make_msg(PEER_LIST, peers=wrong))
            send_frame(peer, make_msg(PEER_LIST))
            send_frame(peer, make_msg(PEER_LIST, peers=[*bad, good]))
            wait_until(lambda: b.node_id in ids(a), 3, "the good entry")
        self.assertEqual(len(logs.output), 5 + len(bad))
        self.assertEqual(dialled, [("127.0.0.1", b.port)])
        self.assertEqual(ids(a), {LARGEST, b.node_id})

    def test_huge_list(self):
        """G3.11: 10,000 entries cause at most MAX_PEERS connection attempts at once."""
        a, dialled, release, handled = self.node(), [], threading.Event(), threading.Event()
        set_handler(a, BROADCAST, lambda conn, msg, payload: handled.set())
        self.addCleanup(release.set)

        def fake_connect(host, port):           # counts attempts and keeps them running
            dialled.append(port)
            release.wait(10)

        a.connect = fake_connect
        peer = self.raw_dial(a, LARGEST, 5000)
        for first in (1000, 11000, 21000):
            entries = [{"node_id": f"{port:032x}", "host": "127.0.0.1", "port": port}
                       for port in range(first, first + 10_000)]
            self.assertLess(len(json.dumps(entries)), 1 << 20)
            send_frame(peer, make_msg(PEER_LIST, peers=entries))
        send_frame(peer, make_msg(BROADCAST))   # handled last, so all three lists are done
        self.assertTrue(handled.wait(5))
        self.assertEqual(sorted(dialled), list(range(1000, 1000 + FAST.MAX_PEERS)))
        self.node("B").connect("127.0.0.1", a.port)
        wait_until(lambda: len(ids(a)) == 2, 2, "a normal peer still joins")
        release.set()

    def test_huge_list_failing_fast(self):
        """G3.11: when every attempt fails at once, 10,000 entries still cause only MAX_PEERS attempts."""
        a, dialled, handled = self.node(), [], threading.Event()
        set_handler(a, BROADCAST, lambda conn, msg, payload: handled.set())
        a.connect = lambda host, port: dialled.append(port)
        peer = self.raw_dial(a, LARGEST, 5000)
        send_frame(peer, make_msg(PEER_LIST, peers=[
            {"node_id": f"{port:032x}", "host": "127.0.0.1", "port": port} for port in range(1000, 11_000)]))
        send_frame(peer, make_msg(BROADCAST))
        self.assertTrue(handled.wait(5))
        a.stop()                                # waits for the last attempts
        self.assertEqual(sorted(dialled), list(range(1000, 1000 + FAST.MAX_PEERS)))

    def test_stop_while_dialling(self):
        """G3.11: stop() doesn't wait for connection attempts to dead addresses."""
        a = self.node(settings=dataclasses.replace(FAST, CONNECT_TIMEOUT_S=5))
        blocked = socket.socket()               # bound but not listening: Windows retries for 2 s
        self.addCleanup(blocked.close)
        blocked.bind(("127.0.0.1", 0))
        peer = self.raw_dial(a, LARGEST, 5000)
        send_frame(peer, make_msg(PEER_LIST, peers=[
            {"node_id": SMALLEST, "host": "127.0.0.1", "port": blocked.getsockname()[1]}]))
        wait_until(lambda: count_open_sockets(a) == 3, 2, "dialling")
        peer.close()                            # only the dial is left to wait for
        t0 = time.monotonic()
        a.stop()
        self.assertLess(time.monotonic() - t0, 1)
        self.assertEqual(count_open_sockets(a), 0)

    def test_no_thread_for_a_dial(self):
        """G3.11: if there is no thread to connect to a peer, the next PEER_LIST tries it again."""
        a, b = self.node(), self.node()
        peer = self.raw_dial(a, LARGEST, 5000)
        entry = {"node_id": b.node_id, "host": "127.0.0.1", "port": b.port}
        with no_threads("dial-") as refused:
            send_frame(peer, make_msg(PEER_LIST, peers=[entry]))
            wait_until(lambda: refused, 2, "one failed attempt")
        send_frame(peer, make_msg(PEER_LIST, peers=[entry]))
        wait_until(lambda: b.node_id in [p.node_id for p in a.peers()], 2, "connected at the second try")

    def test_loopback_address(self):
        """G3.11: a 127.x address from another computer means that computer, not this one."""
        self.assertEqual(real_host("127.0.0.1", "192.168.1.5"), "192.168.1.5")
        self.assertEqual(real_host("127.0.0.1", "127.0.0.1"), "127.0.0.1")
        self.assertEqual(real_host("192.168.1.7", "192.168.1.5"), "192.168.1.7")


if __name__ == "__main__":
    unittest.main()
