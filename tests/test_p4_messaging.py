"""Gate G4: messaging (DEVELOPMENT_PLAN.md §4, §10 P4). Real TCP on 127.0.0.1."""

import queue
import socket
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from tempfile import TemporaryDirectory
from unittest import mock

from peersync.app import build_node
from peersync.events import MESSAGE, MESSAGE_ACKED
from peersync.protocol import ACK, BROADCAST, HELLO, PRIVATE, make_msg, recv_frame, send_frame
from tests.helpers import FAST, ThreadLeakCheck, is_mesh, local_cluster, no_threads, slow, wait_until

RAW_ID = "f" * 32


class Inbox:
    """Collects a node's events, so a test can look at them more than once."""

    def __init__(self, node):
        self.node, self.events = node, []

    def of(self, kind) -> list[dict]:
        while True:
            try:
                self.events.append(self.node.events.get_nowait())
            except queue.Empty:
                return [e.data for e in self.events if e.kind == kind]

    def texts(self) -> list[str]:
        return [m["text"] for m in self.of(MESSAGE)]


class MessagingTestCase(unittest.TestCase):

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = tmp.name
        check = ThreadLeakCheck()           # entered first, so it checks after every node has stopped
        check.__enter__()
        self.addCleanup(check.__exit__, None, None, None)

    def cluster(self, n, settings=FAST):
        cluster = local_cluster(n, self.tmp, settings=settings)
        nodes = cluster.__enter__()
        self.addCleanup(cluster.__exit__, None, None, None)
        return nodes, [Inbox(node) for node in nodes]

    def raw_peer(self, node, node_id=RAW_ID) -> socket.socket:
        """A hand-driven peer that has completed the handshake."""
        sock = socket.create_connection(("127.0.0.1", node.port), timeout=5)
        self.addCleanup(sock.close)
        send_frame(sock, make_msg(HELLO, node_id=node_id, name="raw", listen_port=5000, kind="control", version=1))
        self.assertEqual(recv_frame(sock)[0]["type"], HELLO)
        wait_until(lambda: node_id in [p.node_id for p in node.peers()], 2, "raw peer in table")
        return sock

    def read_acks(self, sock, n) -> list[str]:
        acks = []
        while len(acks) < n:
            msg, _ = recv_frame(sock)
            if msg["type"] == ACK:
                acks.append(msg["reply_to"])
        return acks


def private(to, text="x", **changes) -> dict:
    return make_msg(PRIVATE, **{"from_id": RAW_ID, "from_name": "raw", "to_id": to.node_id, "text": text, **changes})


class TestDelivery(MessagingTestCase):

    def test_everyone_broadcasts(self):
        """G4.1: 5 nodes send 200 broadcasts each at once: 800 per node, none lost or doubled, in order."""
        nodes, inboxes = self.cluster(5)
        start = threading.Barrier(5)

        def send(node):
            start.wait(5)
            return [node.send_broadcast(f"{node.name} {i}") for i in range(200)]

        with ThreadPoolExecutor(5) as pool:
            sent = list(pool.map(send, nodes, timeout=60))
        for me, inbox in zip(nodes, inboxes):
            wait_until(lambda: len(inbox.of(MESSAGE)) >= 800 and len(inbox.of(MESSAGE_ACKED)) >= 800, 20,
                       f"800 messages and 800 ACKs at {me.name}")
        time.sleep(0.2)                         # a quiet moment, so that extra copies would show up
        for me, inbox, my_ids in zip(nodes, inboxes, sent):
            messages = inbox.of(MESSAGE)
            self.assertEqual(len(messages), 800)
            for other in nodes:
                if other is not me:
                    self.assertEqual([m["text"] for m in messages if m["from_id"] == other.node_id],
                                     [f"{other.name} {i}" for i in range(200)])
            self.assertEqual(sorted((a["msg_id"], a["peer_id"]) for a in inbox.of(MESSAGE_ACKED)),
                             sorted((i, p.node_id) for i in my_ids for p in nodes if p is not me))

    @slow
    def test_large_messages_both_ways(self):
        """G4.1: 3 nodes send 100 messages of 64 KB each at once: the full buffers cause no deadlock."""
        nodes, inboxes = self.cluster(3)
        start = threading.Barrier(3)

        def send(node):
            start.wait(5)
            for i in range(100):
                node.send_broadcast(f"{i:03d}" + "x" * (FAST.MAX_TEXT_BYTES - 3))

        with ThreadPoolExecutor(3) as pool:
            list(pool.map(send, nodes, timeout=60))
        for inbox in inboxes:
            wait_until(lambda: (len(inbox.of(MESSAGE)), len(inbox.of(MESSAGE_ACKED))) == (200, 200), 20,
                       "200 messages and 200 ACKs")

    def test_acks_never_block_the_reader(self):
        """G4.1: a peer that sends but doesn't read: its messages still arrive, and no ACK is lost."""
        a = build_node("A", 0, self.tmp, host="127.0.0.1", settings=FAST)
        self.addCleanup(a.stop)
        a.start()
        peer, inbox = self.raw_peer(a), Inbox(a)

        def flood():
            for _ in range(20):
                a.send_to(RAW_ID, make_msg(BROADCAST), bytes(1 << 20))

        with ThreadPoolExecutor(1) as pool:
            job = pool.submit(flood)
            wait_until(a._conns[RAW_ID].send_lock.locked, 2, "the sender has started")
            sent = [private(a, str(i)) for i in range(300)]
            for msg in sent:
                send_frame(peer, msg)
            wait_until(lambda: len(inbox.texts()) == 300, 3, "300 messages although our ACKs can't leave")
            self.assertFalse(job.done(), "the connection was never busy, so this test proved nothing")
            self.assertEqual(sorted(self.read_acks(peer, 300)), sorted(m["msg_id"] for m in sent))
            job.result(5)
        wait_until(lambda: not a._replies, 2, "no ACKs waiting")

    def test_failed_reply_blocks_nothing(self):
        """G4.1: a reply that can't be sent, or gets no thread, doesn't hold up the replies after it."""
        a = self.cluster(1)[0][0]
        peer = self.raw_peer(a)
        conn = a._conns[RAW_ID]
        with self.assertLogs("peersync.node", "ERROR"):
            a.reply(conn, make_msg(ACK, reply_to="\ud800"))         # can't be encoded
            wait_until(lambda: not a._replies, 2, "the bad reply is given up")
        with mock.patch.object(conn, "try_send", return_value=False):       # busy: needs the reply thread
            with no_threads("reply-"), self.assertRaises(RuntimeError):
                a.reply(conn, make_msg(ACK, reply_to="no thread"))
            for i in range(3):
                a.reply(conn, make_msg(ACK, reply_to=str(i)))
        self.assertEqual(self.read_acks(peer, 3), ["0", "1", "2"])
        wait_until(lambda: not a._replies, 2, "no replies waiting")

    def test_broadcast_past_a_dead_peer(self):
        """G4.3: a peer whose connection breaks during a broadcast doesn't stop it for the others."""
        (a, b, c), inboxes = self.cluster(3)
        real_send = a.send_to

        def send_to(node_id, msg, payload=b""):
            if node_id == b.node_id:
                raise ConnectionError("just died")
            real_send(node_id, msg, payload)

        a.send_to = send_to
        a.send_broadcast("hello")
        wait_until(lambda: inboxes[2].texts() == ["hello"], 2, "C gets it")
        self.assertEqual(inboxes[1].texts(), [])

    def test_private(self):
        """G4.2: a private message reaches only its receiver."""
        nodes, inboxes = self.cluster(5)
        a, c = nodes[0], nodes[2]
        msg_id = a.send_private(c.node_id, "secret")
        wait_until(lambda: inboxes[2].of(MESSAGE), 2, "C receives it")
        time.sleep(0.5)                         # the plan's 0.5 s of quiet
        self.assertEqual(inboxes[2].of(MESSAGE), [{"msg_id": msg_id, "from_id": a.node_id, "from_name": a.name,
                                                   "text": "secret", "private": True}])
        for i in (0, 1, 3, 4):
            self.assertEqual(inboxes[i].of(MESSAGE), [], f"node{i} saw a private message")

    def test_missing_peer(self):
        """G4.3: sending to an unknown or departed peer raises ConnectionError; the others are unaffected."""
        (a, b, c), inboxes = self.cluster(3)
        with self.assertRaises(ConnectionError):
            a.send_private("0" * 32, "x")
        b.stop()
        wait_until(lambda: is_mesh([a, c]), 2, "B is gone")
        with self.assertRaises(ConnectionError):
            a.send_private(b.node_id, "x")
        a.send_broadcast("still here")
        wait_until(lambda: inboxes[2].texts() == ["still here"], 2, "C still gets messages")
        wait_until(lambda: not a._features["messaging"]._sent, 2, "nothing left waiting for an ACK")

    def test_peer_leaves_during_broadcasts(self):
        """G4.3: a peer stopping in the middle of a stream costs the other peer nothing."""
        (a, b, c), inboxes = self.cluster(3)
        with ThreadPoolExecutor(1) as pool:
            job = pool.submit(lambda: [a.send_broadcast(str(i)) for i in range(1000)])
            wait_until(lambda: len(inboxes[1].texts()) > 50, 5, "the stream has started")
            b.stop()
            job.result(20)
        wait_until(lambda: len(inboxes[2].texts()) >= 1000, 5, "all messages at C")
        self.assertEqual(inboxes[2].texts(), [str(i) for i in range(1000)])


class TestDuplicates(MessagingTestCase):

    def test_duplicate(self):
        """G4.4: the same msg_id sent 3 times is shown once, and every copy gets an ACK."""
        (a,), (inbox,) = self.cluster(1)
        peer, msg = self.raw_peer(a), private(a)
        for _ in range(3):
            send_frame(peer, msg)
        self.assertEqual(self.read_acks(peer, 3), [msg["msg_id"]] * 3)
        self.assertEqual(len(inbox.of(MESSAGE)), 1)

    def test_duplicate_on_two_connections(self):
        """G4.4: the same message handled by several threads at the same moment is shown once."""
        (a,), (inbox,) = self.cluster(1)
        self.raw_peer(a)
        messaging, conn = a._features["messaging"], a._conns[RAW_ID]
        start = threading.Barrier(8)

        def deliver(msgs):
            for msg in msgs:
                start.wait(5)
                messaging._on_message(conn, msg, b"")

        msgs = [private(a, str(i)) for i in range(200)]
        with ThreadPoolExecutor(8) as pool:
            list(pool.map(deliver, [msgs] * 8, timeout=20))
        self.assertEqual(sorted(inbox.texts()), sorted(str(i) for i in range(200)))

    def test_bad_messages(self):
        """G4.4: a false sender, a wrong receiver or malformed fields are ignored without an ACK."""
        (a,), (inbox,) = self.cluster(1)
        peer = self.raw_peer(a)
        bad = [private(a, from_id=a.node_id), private(a, to_id="0" * 32), private(a, text=5),
               private(a, text=None), private(a, from_name=["x"]), make_msg(ACK), make_msg(ACK, reply_to=[1]),
               make_msg(ACK, reply_to="unknown"), make_msg(BROADCAST), make_msg(PRIVATE)]
        good = private(a, "good")
        with self.assertLogs("peersync.messaging", "WARNING") as logs:
            for msg in [*bad, good]:
                send_frame(peer, msg)
            self.assertEqual(self.read_acks(peer, 1), [good["msg_id"]])
        self.assertEqual(len(logs.output), len(bad) - 1)    # an unknown ACK is simply not ours
        self.assertEqual((inbox.texts(), inbox.of(MESSAGE_ACKED)), (["good"], []))

    @slow
    def test_bounded_memory(self):
        """G4.8: after 50,000 messages, both tables hold no more than MAX_SEEN_MESSAGES entries."""
        (a,), (inbox,) = self.cluster(1)
        peer = self.raw_peer(a)
        messaging, cap = a._features["messaging"], FAST.MAX_SEEN_MESSAGES
        first, last = private(a, "first"), private(a, "last")
        with ThreadPoolExecutor(1) as pool:
            acks = pool.submit(self.read_acks, peer, 50_000)
            for msg in [first, *(private(a, str(i)) for i in range(49_998)), last]:
                send_frame(peer, msg)
            self.assertEqual(acks.result(60)[-1], last["msg_id"])
        self.assertEqual(len(inbox.of(MESSAGE)), 50_000)
        self.assertEqual(len(messaging._seen), cap)
        self.assertIn(last["msg_id"], messaging._seen)
        self.assertNotIn(first["msg_id"], messaging._seen, "the oldest entries must go first")
        for _ in range(cap + 500):                          # this peer never answers with an ACK
            messaging._send(RAW_ID, make_msg(BROADCAST))
            recv_frame(peer)
        self.assertEqual(len(messaging._sent), cap)


class TestAcks(MessagingTestCase):

    def check_rtts(self, inbox, msg_ids, peer):
        wait_until(lambda: len(inbox.of(MESSAGE_ACKED)) >= len(msg_ids), 5, "an ACK for every message")
        acks = inbox.of(MESSAGE_ACKED)
        # In any order: an ACK that had to wait for a busy connection can be overtaken.
        self.assertEqual(sorted((a["msg_id"], a["peer_id"]) for a in acks), sorted((i, peer.node_id) for i in msg_ids))
        for ack in acks:
            self.assertGreater(ack["rtt_ms"], 0)
            self.assertLess(ack["rtt_ms"], 500)

    def test_rtt(self):
        """G4.5: each of 500 messages gets one ACK, with an RTT above 0 and below 500 ms."""
        (a, b), inboxes = self.cluster(2)
        ids = [a.send_private(b.node_id, str(i)) for i in range(500)]
        self.check_rtts(inboxes[0], ids, b)
        self.assertEqual(a._features["messaging"]._sent, {}, "finished messages must be forgotten")

    def test_rtt_is_accurate(self):
        """G4.5: an ACK sent 300 ms late gives an RTT of about 300 ms; a second ACK is ignored."""
        (a,), (inbox,) = self.cluster(1)
        peer = self.raw_peer(a)
        msg_id = a.send_private(RAW_ID, "x")
        while recv_frame(peer)[0]["type"] != PRIVATE:
            pass
        time.sleep(0.3)                         # the delay being measured
        for _ in range(2):
            send_frame(peer, make_msg(ACK, reply_to=msg_id))
        send_frame(peer, private(a))            # when this arrives, both ACKs have been handled
        wait_until(lambda: inbox.of(MESSAGE), 2, "marker")
        (ack,) = inbox.of(MESSAGE_ACKED)
        self.assertAlmostEqual(ack["rtt_ms"], 300, delta=100)

    def test_clock_jump(self):
        """G4.6: when the clock jumps back 1 hour in the middle, every RTT is still correct."""
        (a, b), inboxes = self.cluster(2)
        real, offset = time.time, [0]
        with mock.patch("time.time", lambda: real() + offset[0]):
            ids = []
            for i in range(200):
                if i == 100:
                    offset[0] = -3600
                ids.append(a.send_private(b.node_id, str(i)))
            self.check_rtts(inboxes[0], ids, b)

    def test_ack_before_send_returns(self):
        """G4.5: an ACK that arrives before send_to() has returned still gives an RTT."""
        (a, b), inboxes = self.cluster(2)
        real_send_to = a.send_to

        def slow_send_to(node_id, msg, payload=b""):
            real_send_to(node_id, msg, payload)
            wait_until(lambda: inboxes[1].of(MESSAGE), 2, "B has it")
            time.sleep(0.1)                     # forces the unlucky order

        a.send_to = slow_send_to
        msg_id = a.send_private(b.node_id, "x")
        self.check_rtts(inboxes[0], [msg_id], b)


class TestText(MessagingTestCase):

    def test_unusual_text(self):
        """G4.7: 64 KB, empty, Urdu, emoji, newlines and control characters arrive unchanged."""
        (a, b), inboxes = self.cluster(2)
        limit = FAST.MAX_TEXT_BYTES
        texts = ["x" * limit, "", "السلام علیکم، آپ کیسے ہیں؟", "👩‍💻🎉", "a\nb\r\n\tc", "\x00\x01\x7f\"\\{}",
                 "\x01" * limit, "é" * (limit // 2), " "]
        for text in texts:
            a.send_private(b.node_id, text)
        wait_until(lambda: len(inboxes[1].texts()) >= len(texts), 5, "all texts")
        self.assertEqual(inboxes[1].texts(), texts)

    def test_too_long(self):
        """G4.7: MAX_TEXT_BYTES + 1 is rejected before anything is sent; the limit counts bytes."""
        (a, b), inboxes = self.cluster(2)
        limit = FAST.MAX_TEXT_BYTES
        for text in ("x" * (limit + 1), "é" * (limit // 2) + "x"):
            for send in (a.send_broadcast, lambda t: a.send_private(b.node_id, t)):
                with self.assertRaisesRegex(ValueError, "limit"):
                    send(text)
        a.send_private(b.node_id, "next")
        wait_until(lambda: inboxes[1].texts(), 2, "the next message")
        self.assertEqual(inboxes[1].texts(), ["next"])


if __name__ == "__main__":
    unittest.main()
