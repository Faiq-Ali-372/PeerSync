"""Gate G1: wire protocol (DEVELOPMENT_PLAN.md §4, §10 P1).

The stream tests use real sockets (socket.socketpair is loopback TCP on Windows).
Every socket has a timeout, so a protocol bug shows up as a failure, not a hang.
"""

import hashlib
import json
import random
import socket
import threading
import time
import tracemalloc
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

from peersync import protocol
from peersync.protocol import (
    BROADCAST, CHUNK_DATA, PING, PREFIX, ConnectionClosed, ProtocolError,
    encode_frame, make_msg, recv_frame, send_frame,
)
from tests.helpers import ThreadLeakCheck, slow

SOCKET_TIMEOUT_S = 30
SEED = 20261225


def raw_frame(header: bytes, payload: bytes = b"") -> bytes:
    """A frame with correct lengths around any header bytes, valid or not."""
    return PREFIX.pack(len(header), len(payload)) + header + payload


class SocketTestCase(unittest.TestCase):

    def pair(self) -> tuple[socket.socket, socket.socket]:
        a, b = socket.socketpair()
        for s in (a, b):
            s.settimeout(SOCKET_TIMEOUT_S)
            s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            self.addCleanup(s.close)
        return a, b


class TestRoundTrip(SocketTestCase):

    def test_round_trip(self):
        """G1.1: Unicode, nested objects and binary payloads come back identical."""
        a, b = self.pair()
        cases = [
            (make_msg(PING), b""),
            (make_msg(BROADCAST, text="السلام علیکم 👋🏽\n\t\"quoted\" \\ \x00"), b""),
            (make_msg(CHUNK_DATA, index=0, nested={"a": [1, 2.5, None, True, {"ب": []}]}), bytes(range(256))),
            (make_msg(CHUNK_DATA, index=2**60), b"\x00" * 1000),
        ]
        for msg, payload in cases:
            with self.subTest(msg=msg):
                send_frame(a, msg, payload)
                got_msg, got_payload = recv_frame(b)
                self.assertEqual(got_msg, msg)
                self.assertEqual(got_payload, payload)


class TestStreamReassembly(SocketTestCase):

    def make_stream(self, count: int, max_payload: int) -> tuple[bytes, list]:
        rng = random.Random(SEED)
        frames = [(make_msg(CHUNK_DATA, index=i), rng.randbytes(rng.randint(0, max_payload)))
                  for i in range(count)]
        return b"".join(encode_frame(m, p) for m, p in frames), frames

    def check_stream(self, send, frames) -> None:
        """Run send(sock) in a thread and check that exactly `frames` arrive, in order."""
        a, b = self.pair()
        with ThreadLeakCheck(), ThreadPoolExecutor(1) as pool:
            sender = pool.submit(send, a)
            for i, (msg, payload) in enumerate(frames):
                got_msg, got_payload = recv_frame(b)
                self.assertEqual(got_msg, msg, f"frame {i}, seed {SEED}")
                # assertTrue: a failing assertEqual would print up to 256 KiB of bytes
                self.assertTrue(got_payload == payload, f"payload of frame {i} differs, seed {SEED}")
            sender.result(SOCKET_TIMEOUT_S)
            a.close()
            with self.assertRaises(ConnectionClosed, msg="extra bytes after the last frame"):
                recv_frame(b)

    @staticmethod
    def send_in_pieces(stream: bytes, max_piece: int, pause_every: int):
        def send(sock):
            rng = random.Random(SEED)
            view, pos, n = memoryview(stream), 0, 0
            while pos < len(stream):
                size = rng.randint(1, max_piece)
                sock.sendall(view[pos:pos + size])
                pos += size
                n += 1
                if n % pause_every == 0:
                    time.sleep(0.001)       # pacing only: lets the receiver see a partial frame
        return send

    def test_frames_stuck_together(self):
        """G1.2: 1,000 frames of 0-256 KiB sent in one sendall arrive in order, byte for byte."""
        stream, frames = self.make_stream(1000, 256 * 1024)
        self.check_stream(lambda s: s.sendall(stream), frames)

    @slow
    def test_frames_split_large_pieces(self):
        """G1.3: the G1.2 stream sent in random pieces of 1-65,536 bytes is reassembled."""
        stream, frames = self.make_stream(1000, 256 * 1024)
        self.check_stream(self.send_in_pieces(stream, 65536, pause_every=4), frames)

    def test_frames_split_tiny_pieces(self):
        """G1.3: a stream of 1,000 frames sent in random pieces of 1-7 bytes is reassembled."""
        stream, frames = self.make_stream(1000, 1024)
        self.check_stream(self.send_in_pieces(stream, 7, pause_every=500), frames)

    def test_truncation_at_every_byte(self):
        """G1.4: a 300-byte frame cut at any byte gives ConnectionClosed, never a message."""
        msg = make_msg(CHUNK_DATA, index=1)
        frame = encode_frame(msg, b"x" * (300 - len(encode_frame(msg))))
        self.assertEqual(len(frame), 300)
        for cut in range(300):
            a, b = socket.socketpair()
            with a, b:
                b.settimeout(5)
                a.sendall(frame[:cut])
                a.close()
                with self.assertRaises(ConnectionClosed, msg=f"cut at byte {cut}"):
                    recv_frame(b)
        a, b = self.pair()
        a.sendall(frame)
        self.assertEqual(recv_frame(b)[0], msg)


class TestHostileInput(SocketTestCase):

    def test_lying_lengths(self):
        """G1.5: impossible lengths are refused within 100 ms, with no wait and no big allocation."""
        cases = {
            "header 0": (0, 0),
            "header limit+1": (protocol.MAX_HEADER_BYTES + 1, 0),
            "header 4 GiB": (0xFFFFFFFF, 0),            # largest value the field can hold
            "payload limit+1": (10, protocol.MAX_PAYLOAD_BYTES + 1),
            "payload 4 GiB": (10, 0xFFFFFFFF),
        }
        for name, lengths in cases.items():
            with self.subTest(name):
                a, b = self.pair()
                b.settimeout(2)
                a.sendall(PREFIX.pack(*lengths))        # the sender stays connected and sends no body
                tracemalloc.start()
                try:
                    t0 = time.monotonic()
                    with self.assertRaises(ProtocolError):
                        recv_frame(b)
                    elapsed = time.monotonic() - t0
                    peak = tracemalloc.get_traced_memory()[1]
                finally:
                    tracemalloc.stop()
                self.assertLess(elapsed, 0.1)
                self.assertLess(peak, 256 * 1024, "allocated memory for a length it should refuse")

    def test_exact_limits(self):
        """G1.6: exactly the limit is accepted and limit + 1 refused, when encoding and decoding."""
        def header_of(size: int) -> dict:
            base = len(json.dumps({"type": PING, "p": ""}, separators=(",", ":")))
            return {"type": PING, "p": "a" * (size - base)}

        with mock.patch.multiple(protocol, MAX_HEADER_BYTES=200, MAX_PAYLOAD_BYTES=500):
            a, b = self.pair()
            send_frame(a, header_of(200), b"x" * 500)
            self.assertEqual(recv_frame(b), (header_of(200), b"x" * 500))
            for header, payload in ((header_of(201), b""), (header_of(200), b"x" * 501)):
                with self.subTest(header=len(str(header)), payload=len(payload)):
                    with self.assertRaises(ValueError):
                        encode_frame(header, payload)
                    a, b = self.pair()
                    a.sendall(raw_frame(json.dumps(header, separators=(",", ":")).encode(), payload))
                    with self.assertRaises(ProtocolError):
                        recv_frame(b)

    BAD_HEADERS = {
        "invalid UTF-8": b'{"type":"PING","x":"\xff\xfe"}',
        "UTF-8 encoded surrogate": b'{"type":"PING","x":"\xed\xa0\x80"}',
        "UTF-16 instead of UTF-8": '{"type":"PING"}'.encode("utf-16-le"),
        "not JSON": b"hello",
        "array": b'["type","PING"]',
        "null": b"null",
        "number": b"42",
        "missing type": b'{"msg_id":"1"}',
        "type is a number": b'{"type":5}',
        "nested 100,000 deep": b'{"type":"PING","x":' + b"[" * 100_000 + b"]" * 100_000 + b"}",
        "half a surrogate pair": rb'{"type":"PING","x":"\ud800"}',
        "half a pair, deep inside": rb'{"type":"PING","x":[{"y":"a\uDC00b"}]}',
        "half a pair in a field name": rb'{"type":"PING","\udfff":1}',
        "5,000-digit integer": b'{"type":"PING","x":' + b"9" * 5000 + b"}",
    }

    def test_bad_headers(self):
        """G1.7: every malformed header raises ProtocolError and nothing else."""
        for name, header in self.BAD_HEADERS.items():
            with self.subTest(name):
                a, b = self.pair()
                a.sendall(raw_frame(header))
                with self.assertRaises(ProtocolError):
                    recv_frame(b)

    def test_escaped_unicode(self):
        """G1.7: a correct pair of escapes, or the text of one, is no error; half a pair is (BAD_HEADERS)."""
        for sent, expected in ((rb"\ud83d\ude00", "\U0001f600"), (rb"\\ud800", r"\ud800")):
            a, b = self.pair()
            a.sendall(raw_frame(b'{"type":"PING","x":"' + sent + b'"}'))
            self.assertEqual(recv_frame(b)[0]["x"], expected)

    def test_stream_aligned_after_bad_header(self):
        """G1.8: after a bad header (with a payload), the next good frame is read correctly."""
        good = make_msg(BROADCAST, text="still here")
        for name, header in self.BAD_HEADERS.items():
            with self.subTest(name):
                a, b = self.pair()
                a.sendall(raw_frame(header, b"junk payload") + encode_frame(good, b"data"))
                with self.assertRaises(ProtocolError):
                    recv_frame(b)
                self.assertEqual(recv_frame(b), (good, b"data"))


class TestEncoding(unittest.TestCase):

    def test_bad_input_sends_nothing(self):
        """G1.9: input that can't be encoded raises before any byte reaches the socket."""
        cases = {
            "list": (["type"], b""),
            "None": (None, b""),
            "no type": ({"msg_id": "1"}, b""),
            "type not a string": ({"type": 5}, b""),
            "set value": (make_msg(PING, x={1, 2}), b""),
            "bytes value": (make_msg(PING, x=b"raw"), b""),
            "lone surrogate": (make_msg(PING, x="\ud800"), b""),
            "header too big": (make_msg(PING, x="a" * protocol.MAX_HEADER_BYTES), b""),
            "payload too big": (make_msg(PING), bytes(protocol.MAX_PAYLOAD_BYTES + 1)),
        }
        for name, (msg, payload) in cases.items():
            with self.subTest(name):
                sock = mock.Mock(spec=socket.socket)
                with self.assertRaises((ValueError, TypeError)):
                    send_frame(sock, msg, payload)
                self.assertEqual(sock.method_calls, [], "bytes were sent before the error")

    def test_reserved_fields(self):
        """G1.12: fields can't overwrite type, msg_id or ts; unknown types are refused."""
        for name, value in (("type", "X"), ("msg_id", "1"), ("ts", 0)):
            with self.subTest(name), self.assertRaisesRegex(ValueError, name):
                make_msg(PING, **{name: value})
        for bad in ("NOPE", "ping", ""):
            with self.subTest(bad), self.assertRaises(ValueError):
                make_msg(bad)

    def test_unique_ids(self):
        """G1.13: 100,000 messages have 100,000 different msg_ids."""
        self.assertEqual(len({make_msg(PING)["msg_id"] for _ in range(100_000)}), 100_000)


class TestConcurrency(SocketTestCase):

    def test_concurrent_senders(self):
        """G1.10: 8 threads x 500 frames sharing a lock: 4,000 valid frames, per-thread order kept."""
        a, b = self.pair()
        lock, start = threading.Lock(), threading.Barrier(8)

        def sender(tid: int) -> None:
            rng = random.Random(SEED + tid)
            start.wait(SOCKET_TIMEOUT_S)
            for seq in range(500):
                payload = bytes([tid]) * rng.randint(0, 8192)
                msg = make_msg(CHUNK_DATA, tid=tid, seq=seq, size=len(payload))
                with lock:
                    send_frame(a, msg, payload)

        seen: dict[int, list[int]] = {tid: [] for tid in range(8)}
        with ThreadLeakCheck(), ThreadPoolExecutor(8) as pool:
            jobs = [pool.submit(sender, tid) for tid in range(8)]
            for _ in range(4000):
                msg, payload = recv_frame(b)
                self.assertTrue(payload == bytes([msg["tid"]]) * msg["size"], f"corrupted frame {msg}")
                seen[msg["tid"]].append(msg["seq"])
            for job in jobs:
                job.result(SOCKET_TIMEOUT_S)
        self.assertEqual(seen, {tid: list(range(500)) for tid in range(8)})

    def test_full_duplex(self):
        """G1.11: both sides send 50 MiB at once over real TCP: no deadlock, under 30 s, hashes match."""
        chunk, count = 1024 * 1024, 50
        with socket.create_server(("127.0.0.1", 0)) as server:
            server.settimeout(5)
            left = socket.create_connection(server.getsockname(), timeout=SOCKET_TIMEOUT_S)
            self.addCleanup(left.close)
            right, _ = server.accept()
            self.addCleanup(right.close)
            right.settimeout(SOCKET_TIMEOUT_S)

        def send_all(sock, seed: int) -> str:
            rng, h = random.Random(seed), hashlib.sha256()
            for i in range(count):
                data = rng.randbytes(chunk)
                h.update(data)
                send_frame(sock, make_msg(CHUNK_DATA, index=i), data)
            return h.hexdigest()

        def recv_all(sock) -> str:
            h = hashlib.sha256()
            for i in range(count):
                msg, data = recv_frame(sock)
                if (msg["index"], len(data)) != (i, chunk):
                    raise AssertionError(f"expected chunk {i}, got {msg['index']} with {len(data)} bytes")
                h.update(data)
            return h.hexdigest()

        t0 = time.monotonic()
        with ThreadLeakCheck(), ThreadPoolExecutor(4) as pool:
            sent_l, sent_r = pool.submit(send_all, left, SEED), pool.submit(send_all, right, SEED + 1)
            got_l, got_r = pool.submit(recv_all, left), pool.submit(recv_all, right)
            results = [f.result(SOCKET_TIMEOUT_S) for f in (sent_l, got_r, sent_r, got_l)]
        self.assertLess(time.monotonic() - t0, 30)
        self.assertEqual(results[0], results[1], "left -> right data differs")
        self.assertEqual(results[2], results[3], "right -> left data differs")
        self.assertNotEqual(results[0], results[2])


if __name__ == "__main__":
    unittest.main()
