"""Gate G0.2: Settings validation (DEVELOPMENT_PLAN.md §8, §10 P0)."""

import dataclasses
import math
import unittest

from peersync import protocol
from peersync.config import DEFAULT_PORT, PROTOCOL_VERSION, Settings
from tests.helpers import FAST


class TestSettingsValidation(unittest.TestCase):

    def test_defaults_valid(self):
        """G0.2: the default Settings and the FAST test Settings are valid and match plan §8."""
        s = Settings()
        self.assertEqual(s.CHUNK_SIZE, 1024 * 1024)
        self.assertEqual((s.CONNECT_TIMEOUT_S, s.HANDSHAKE_TIMEOUT_S), (5, 5))
        self.assertEqual((s.PING_INTERVAL_S, s.PEER_TIMEOUT_S, s.CHUNK_TIMEOUT_S), (5, 15, 10))
        self.assertEqual((s.MAX_CHUNK_RETRIES, s.MAX_PEER_FAILURES), (3, 3))
        self.assertEqual((s.WHO_HAS_WAIT_S, s.PROGRESS_EVENT_HZ), (1.0, 5))
        self.assertEqual((s.MAX_TEXT_BYTES, s.SOCKET_BUF_BYTES), (64 * 1024, 4 * 1024 * 1024))
        self.assertEqual((s.MAX_PEERS, s.LEAVE_WAIT_S, s.MAX_SEEN_MESSAGES, s.REQUESTS_IN_FLIGHT, s.UPLOAD_BURST_S),
                         (100, 1.0, 10_000, 2, 0.1))
        self.assertEqual((s.SOURCE_WAIT_S, s.SOURCE_RETRY_S), (120, 2.0))
        self.assertEqual((s.RECONNECT_TRIES, s.RECONNECT_WAIT_S), (6, 2.0))
        self.assertEqual((PROTOCOL_VERSION, DEFAULT_PORT), (1, 50500))
        self.assertEqual((FAST.PING_INTERVAL_S, FAST.PEER_TIMEOUT_S, FAST.HANDSHAKE_TIMEOUT_S,
                          FAST.CHUNK_TIMEOUT_S, FAST.WHO_HAS_WAIT_S), (0.2, 0.8, 1, 1, 0.3))

    def test_frozen(self):
        """G0.2: Settings cannot be changed after creation (shared safely between threads)."""
        s = Settings()
        with self.assertRaises(dataclasses.FrozenInstanceError):
            s.CHUNK_SIZE = 5

    def test_peer_timeout_must_exceed_two_pings(self):
        """G0.2: PEER_TIMEOUT_S <= 2*PING_INTERVAL_S is rejected; just above is accepted."""
        for timeout in (10, 9.99, 1, 0.5):           # all <= 2 * 5
            with self.subTest(timeout=timeout), self.assertRaisesRegex(ValueError, "PEER_TIMEOUT_S"):
                Settings(PING_INTERVAL_S=5, PEER_TIMEOUT_S=timeout)
        self.assertEqual(Settings(PING_INTERVAL_S=5, PEER_TIMEOUT_S=10.001).PEER_TIMEOUT_S, 10.001)

    def test_chunk_size_bounds(self):
        """G0.2: CHUNK_SIZE <= 0 or > MAX_PAYLOAD_BYTES is rejected; exactly the limit is accepted."""
        for bad in (0, -1, protocol.MAX_PAYLOAD_BYTES + 1):
            with self.subTest(chunk_size=bad), self.assertRaisesRegex(ValueError, "CHUNK_SIZE"):
                Settings(CHUNK_SIZE=bad)
        self.assertEqual(Settings(CHUNK_SIZE=protocol.MAX_PAYLOAD_BYTES).CHUNK_SIZE,
                         protocol.MAX_PAYLOAD_BYTES)
        self.assertEqual(Settings(CHUNK_SIZE=1).CHUNK_SIZE, 1)

    def test_every_field_rejects_non_positive_and_non_finite(self):
        """G0.2: every field rejects 0, negatives, NaN and infinity, and names the field."""
        for f in dataclasses.fields(Settings):
            for bad in (0, -1, -0.5, math.nan, math.inf, -math.inf):
                with self.subTest(field=f.name, value=bad), self.assertRaisesRegex(ValueError, f.name):
                    Settings(**{f.name: bad})

    def test_types_enforced(self):
        """G0.2: int fields reject floats, all fields reject bool/str/None."""
        int_fields = [f.name for f in dataclasses.fields(Settings) if f.type is int]
        self.assertIn("CHUNK_SIZE", int_fields)
        for name in int_fields:
            with self.subTest(field=name), self.assertRaisesRegex(ValueError, name):
                Settings(**{name: 2.5})
        for f in dataclasses.fields(Settings):
            for bad in (True, False, "5", None):
                with self.subTest(field=f.name, value=bad), self.assertRaisesRegex(ValueError, f.name):
                    Settings(**{f.name: bad})

    def test_text_limit_fits_header(self):
        """G0.2: a MAX_TEXT_BYTES that could overflow the JSON header in the worst case is rejected."""
        with self.assertRaisesRegex(ValueError, "MAX_TEXT_BYTES"):
            Settings(MAX_TEXT_BYTES=protocol.MAX_HEADER_BYTES // 2)

    def test_reports_all_problems(self):
        """G0.2: one ValueError lists every invalid field, not just the first."""
        with self.assertRaises(ValueError) as ctx:
            Settings(CHUNK_SIZE=0, CHUNK_TIMEOUT_S=-1, MAX_CHUNK_RETRIES=1.5)
        msg = str(ctx.exception)
        for name in ("CHUNK_SIZE", "CHUNK_TIMEOUT_S", "MAX_CHUNK_RETRIES"):
            self.assertIn(name, msg)


if __name__ == "__main__":
    unittest.main()
