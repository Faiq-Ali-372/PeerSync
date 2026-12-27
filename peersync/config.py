"""All tunable PeerSync values (DEVELOPMENT_PLAN.md §8).

Every timeout, size and limit lives in the frozen `Settings` dataclass, and each
`Node` receives its own `Settings`. Tests pass fast timings (for example
`Settings(PING_INTERVAL_S=0.2, PEER_TIMEOUT_S=0.8)`) without touching globals,
and no other module contains magic numbers (rule checked by test G0.5).
"""

import math
from dataclasses import dataclass, fields

from peersync import protocol

PROTOCOL_VERSION = 1
DEFAULT_PORT = 50500

# A chat message travels inside the JSON header. json.dumps can grow text up to
# 6x (a control character becomes "\u00XX"), so the longest allowed message must
# still fit in the header limit even in that worst case, with room to spare for
# the other fields.
_JSON_WORST_CASE_GROWTH = 6
_HEADER_SPARE_BYTES = 4096


@dataclass(frozen=True)
class Settings:
    """Tunable values. Construction fails with ValueError if any are invalid."""

    CHUNK_SIZE: int = 1 * 1024 * 1024       # 1 MiB
    CONNECT_TIMEOUT_S: float = 5            # TCP connect to a peer
    HANDSHAKE_TIMEOUT_S: float = 5          # a new connection must send HELLO within this time
    PING_INTERVAL_S: float = 5
    PEER_TIMEOUT_S: float = 15              # unreachable after this long with no traffic
    CHUNK_TIMEOUT_S: float = 10             # a source must answer a CHUNK_REQUEST within this time
    MAX_CHUNK_RETRIES: int = 3              # per chunk, before the download fails
    MAX_PEER_FAILURES: int = 3              # bad answers in a row from one source, before it is dropped
    REQUESTS_IN_FLIGHT: int = 2             # chunks asked from one source before the first arrives (ADR 0009)
    WHO_HAS_WAIT_S: float = 1.0             # how long to collect HAVE replies
    SOURCE_WAIT_S: float = 120              # all sources lost: fail after this long without a new chunk
    SOURCE_RETRY_S: float = 2.0             # while waiting for a source: ask again after this long
    PROGRESS_EVENT_HZ: float = 5
    MAX_TEXT_BYTES: int = 64 * 1024         # longest chat message
    SOCKET_BUF_BYTES: int = 4 * 1024 * 1024
    MAX_PEERS: int = 100                    # PEER_LIST entries used, and connection attempts at once
    UPLOAD_BURST_S: float = 0.1             # with an upload limit: seconds of upload that may go out at once
    RECONNECT_TRIES: int = 6                # attempts to reach a peer that was lost without a BYE
    RECONNECT_WAIT_S: float = 2.0           # before the first attempt; then twice as long each time
    LEAVE_WAIT_S: float = 1.0               # how long stop() waits for peers to read our BYE
    MAX_SEEN_MESSAGES: int = 10_000         # message IDs remembered to drop duplicates

    def __post_init__(self) -> None:
        errors: list[str] = []

        # Every field must have the declared type (bool is rejected even though
        # it is a subclass of int) and be a finite number greater than zero.
        for f in fields(self):
            value = getattr(self, f.name)
            if isinstance(value, bool):
                errors.append(f"{f.name} must be a number, not bool")
                continue
            if f.type in (int, "int"):
                if not isinstance(value, int):
                    errors.append(f"{f.name} must be an int, got {type(value).__name__}")
                    continue
            elif not isinstance(value, (int, float)):
                errors.append(f"{f.name} must be a number, got {type(value).__name__}")
                continue
            if not math.isfinite(value) or value <= 0:
                errors.append(f"{f.name} must be finite and > 0, got {value!r}")

        if errors:  # the cross-field checks below need valid numbers
            raise ValueError("invalid Settings: " + "; ".join(errors))

        # A peer must miss at least two pings before it is declared unreachable;
        # otherwise one delayed PONG would cause a false alarm.
        if self.PEER_TIMEOUT_S <= 2 * self.PING_INTERVAL_S:
            errors.append(
                f"PEER_TIMEOUT_S ({self.PEER_TIMEOUT_S}) must be greater than "
                f"2 * PING_INTERVAL_S ({2 * self.PING_INTERVAL_S})")
        # A chunk travels as one frame payload.
        if self.CHUNK_SIZE > protocol.MAX_PAYLOAD_BYTES:
            errors.append(
                f"CHUNK_SIZE ({self.CHUNK_SIZE}) exceeds protocol.MAX_PAYLOAD_BYTES "
                f"({protocol.MAX_PAYLOAD_BYTES})")
        if self.MAX_TEXT_BYTES * _JSON_WORST_CASE_GROWTH + _HEADER_SPARE_BYTES > protocol.MAX_HEADER_BYTES:
            errors.append(
                f"MAX_TEXT_BYTES ({self.MAX_TEXT_BYTES}) is too large to always fit in "
                f"protocol.MAX_HEADER_BYTES ({protocol.MAX_HEADER_BYTES})")

        if errors:
            raise ValueError("invalid Settings: " + "; ".join(errors))
