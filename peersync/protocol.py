"""PeerSync wire protocol: how messages travel over a TCP connection.

TCP delivers a stream of bytes, not separate messages. One send() can arrive
split across several recv() calls, and several send()s can arrive in a single
recv(). Every message is therefore sent as a *frame* that begins with its own
lengths, so the receiver can cut the stream back into the original messages:

    +-----------------+------------------+---------------+------------------+
    | header_len  (4) | payload_len  (4) | header (JSON) | payload (bytes)  |
    +-----------------+------------------+---------------+------------------+

- Both lengths are unsigned 32-bit big-endian integers.
- The header is a UTF-8 JSON object that always has a string "type" field.
- The payload is optional raw bytes. File chunks travel here so they are never
  base64-encoded inside JSON, which would make them 33% larger and cost CPU.

These functions are not thread-safe on their own. When several threads send on
the same socket, they must share one lock per connection; otherwise their frames
can interleave and corrupt the stream.
"""

import json
import re
import socket
import struct
import time
import uuid

PREFIX = struct.Struct("!II")      # header_len, payload_len
MAX_HEADER_BYTES = 1 << 20         # 1 MiB: far more than any control message needs
MAX_PAYLOAD_BYTES = 64 << 20       # 64 MiB: upper bound for a single file chunk
MAX_NAME_CHARS = 255               # of a node's name; keeps a PEER_LIST far below the header limit
_SURROGATE_ESCAPE_RE = re.compile(rb"\\u[dD]")   # may be half a character; see recv_frame


class ProtocolError(Exception):
    """The peer sent bytes that are not a valid frame. Close the connection."""


class ConnectionClosed(Exception):
    """The peer closed the connection (cleanly or in the middle of a frame)."""


# ---- message types ------------------------------------------------------------
# Connection and discovery
HELLO = "HELLO"                    # first message: node_id, name, listen_port
PEER_LIST = "PEER_LIST"            # known peers: [{node_id, host, port, name}]
PING = "PING"                      # liveness check
PONG = "PONG"
BYE = "BYE"                        # clean disconnect
# Messaging
BROADCAST = "BROADCAST"            # text to every peer
PRIVATE = "PRIVATE"                # text to one peer
ACK = "ACK"                        # receipt for a message (used to measure round-trip time)
# File sharing and parallel multi-source download
FILE_ANNOUNCE = "FILE_ANNOUNCE"    # "I am sharing this file": file_id, name, size
WHO_HAS = "WHO_HAS"                # "who can serve file_id?"
HAVE = "HAVE"                      # "I can serve file_id"
MANIFEST_REQUEST = "MANIFEST_REQUEST"
MANIFEST = "MANIFEST"              # file_id, name, size, chunk_size, file_sha256, chunk_hashes
CHUNK_REQUEST = "CHUNK_REQUEST"    # file_id, index
CHUNK_DATA = "CHUNK_DATA"          # file_id, index; payload = chunk bytes
CHUNK_ERROR = "CHUNK_ERROR"        # file_id, index, reason
ERROR = "ERROR"                    # generic error reply: reason

ALL_TYPES = frozenset({
    HELLO, PEER_LIST, PING, PONG, BYE,
    BROADCAST, PRIVATE, ACK,
    FILE_ANNOUNCE, WHO_HAS, HAVE, MANIFEST_REQUEST, MANIFEST,
    CHUNK_REQUEST, CHUNK_DATA, CHUNK_ERROR, ERROR,
})
RESERVED_FIELDS = ("type", "msg_id", "ts")     # set only by make_msg


def make_msg(msg_type: str, **fields) -> dict:
    """Build a message header with a unique msg_id and a send timestamp."""
    if msg_type not in ALL_TYPES:
        raise ValueError(f"unknown message type: {msg_type!r}")
    clash = [name for name in RESERVED_FIELDS if name in fields]
    if clash:
        raise ValueError(f"reserved field(s) can't be set: {', '.join(clash)}")
    msg = {"type": msg_type, "msg_id": uuid.uuid4().hex, "ts": time.time()}
    msg.update(fields)
    return msg


def encode_frame(msg: dict, payload: bytes = b"") -> bytes:
    """Turn a header dict and an optional payload into the bytes of one frame."""
    if not isinstance(msg, dict) or not isinstance(msg.get("type"), str):
        raise ValueError("message must be a dict with a string 'type' field")
    header = json.dumps(msg, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    if len(header) > MAX_HEADER_BYTES:
        raise ValueError(f"header is {len(header)} bytes; limit is {MAX_HEADER_BYTES}")
    if len(payload) > MAX_PAYLOAD_BYTES:
        raise ValueError(f"payload is {len(payload)} bytes; limit is {MAX_PAYLOAD_BYTES}")
    # One buffer, one sendall: the frame leaves in as few TCP segments as possible.
    return b"".join((PREFIX.pack(len(header), len(payload)), header, payload))


def send_frame(sock: socket.socket, msg: dict, payload: bytes = b"") -> None:
    """Send one frame. Hold the connection's send lock if other threads also send."""
    sock.sendall(encode_frame(msg, payload))


def recv_exact(sock: socket.socket, n: int) -> bytearray:
    """Read exactly n bytes, calling recv as many times as TCP needs."""
    buf = bytearray(n)
    view = memoryview(buf)
    got = 0
    while got < n:
        k = sock.recv_into(view[got:], n - got)
        if k == 0:
            raise ConnectionClosed(f"connection closed after {got} of {n} bytes")
        got += k
    return buf


class DeadlineReader:
    """Gives recv_frame one deadline for the whole frame.

    A plain socket timeout restarts on every byte received, so a client sending one
    byte per second could hold a handshake or a download open for ever.
    """

    def __init__(self, sock: socket.socket, timeout: float):
        self._sock = sock
        self._deadline = time.monotonic() + timeout

    def recv_into(self, buffer, nbytes: int) -> int:
        remaining = self._deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("the peer took too long to answer")
        self._sock.settimeout(remaining)
        return self._sock.recv_into(buffer, nbytes)


def recv_frame(sock: socket.socket) -> tuple[dict, bytearray]:
    """Read one frame and return (header dict, payload).

    Raises ConnectionClosed when the peer disconnects, and ProtocolError when the
    bytes are not a valid frame. After a ProtocolError, close the connection.
    """
    header_len, payload_len = PREFIX.unpack(recv_exact(sock, PREFIX.size))
    if header_len == 0 or header_len > MAX_HEADER_BYTES:
        raise ProtocolError(f"invalid header length {header_len}")
    if payload_len > MAX_PAYLOAD_BYTES:
        raise ProtocolError(f"payload length {payload_len} exceeds limit")
    raw_header = recv_exact(sock, header_len)
    payload = recv_exact(sock, payload_len) if payload_len else bytearray()
    try:
        # Decode explicitly: json.loads(bytes) guesses the encoding and would accept UTF-16.
        msg = json.loads(raw_header.decode("utf-8"))
        # JSON can also write a character as two halves, such as "\ud83d\ude00". One half alone is
        # not text: it could never be sent on, shown or stored. So refuse it here, once for all.
        if _SURROGATE_ESCAPE_RE.search(raw_header):
            json.dumps(msg, ensure_ascii=False).encode("utf-8")
    except (ValueError, RecursionError) as e:   # bad UTF-8, bad JSON, or absurdly deep nesting
        raise ProtocolError(f"header is not valid JSON: {e}") from e
    if not isinstance(msg, dict) or not isinstance(msg.get("type"), str):
        raise ProtocolError("header must be a JSON object with a string 'type' field")
    return msg, payload
