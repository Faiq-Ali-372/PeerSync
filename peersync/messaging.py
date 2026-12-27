"""Messaging: BROADCAST / PRIVATE / ACK and round-trip time (plan §4, P4).

Every message is answered with an ACK. The sender measures the time from sending to the
ACK on its own clock, because the clocks of two computers are never exactly equal.
"""

import logging
import threading
import time

from peersync.connection import Connection
from peersync.events import MESSAGE, MESSAGE_ACKED, Event
from peersync.node import Node
from peersync.protocol import ACK, BROADCAST, PRIVATE, make_msg

log = logging.getLogger(__name__)


class Messaging:

    def __init__(self, node: Node):
        self.node = node
        self._lock = threading.Lock()                       # protects the two tables below
        self._seen: dict[str, None] = {}                    # msg_ids received; a dict keeps their order
        self._sent: dict[tuple[str, str], float] = {}       # (msg_id, peer) -> time sent, until its ACK
        node.register_handler(BROADCAST, self._on_message)
        node.register_handler(PRIVATE, self._on_message)
        node.register_handler(ACK, self._on_ack)

    # ---------------------------------------------------------------- sending

    def send_broadcast(self, text: str) -> str:
        """Send to every peer and return the msg_id. A peer that fails doesn't stop the others."""
        self._check_text(text)
        msg = make_msg(BROADCAST, from_id=self.node.node_id, from_name=self.node.name, text=text)
        for peer in self.node.peers():
            try:
                self._send(peer.node_id, msg)
            except ConnectionError as e:
                log.warning("broadcast to %s failed: %s", peer.node_id, e)
        return msg["msg_id"]

    def send_private(self, node_id: str, text: str) -> str:
        """Send to one peer and return the msg_id. Raises ConnectionError if it isn't connected."""
        self._check_text(text)
        msg = make_msg(PRIVATE, from_id=self.node.node_id, from_name=self.node.name, to_id=node_id, text=text)
        self._send(node_id, msg)
        return msg["msg_id"]

    def _check_text(self, text: str) -> None:
        size, limit = len(text.encode("utf-8")), self.node.settings.MAX_TEXT_BYTES
        if size > limit:
            raise ValueError(f"message is {size} bytes; the limit is {limit}")

    def _send(self, node_id: str, msg: dict) -> None:
        key = (msg["msg_id"], node_id)
        with self._lock:
            # Stored before sending: the ACK can arrive before send_to() even returns.
            self._sent[key] = time.perf_counter()
            self._trim(self._sent)
        try:
            self.node.send_to(node_id, msg)
        except ConnectionError:
            with self._lock:
                self._sent.pop(key, None)
            raise

    def _trim(self, table: dict) -> None:
        """Forget the oldest entries, so a long session can't fill the memory."""
        while len(table) > self.node.settings.MAX_SEEN_MESSAGES:
            del table[next(iter(table))]

    # -------------------------------------------------------------- receiving

    def _on_message(self, conn: Connection, msg: dict, payload: bytes) -> None:
        private = msg["type"] == PRIVATE
        # The connection tells us who the sender really is; the message can claim anything.
        if msg.get("from_id") != conn.peer_id or (private and msg.get("to_id") != self.node.node_id):
            log.warning("ignored a message with a wrong sender or receiver from %s", conn.peer_id)
            return
        msg_id, name, text = msg.get("msg_id"), msg.get("from_name"), msg.get("text")
        if not all(isinstance(value, str) for value in (msg_id, name, text)):
            log.warning("ignored a malformed message from %s", conn.peer_id)
            return
        with self._lock:                    # check and add in one step
            duplicate = msg_id in self._seen
            if not duplicate:
                self._seen[msg_id] = None
                self._trim(self._seen)
        if not duplicate:
            self.node.events.put(Event(MESSAGE, {"msg_id": msg_id, "from_id": conn.peer_id, "from_name": name,
                                                 "text": text, "private": private}))
        self.node.reply(conn, make_msg(ACK, reply_to=msg_id))

    def _on_ack(self, conn: Connection, msg: dict, payload: bytes) -> None:
        now = time.perf_counter()
        reply_to = msg.get("reply_to")
        if not isinstance(reply_to, str):
            log.warning("ignored a malformed ACK from %s", conn.peer_id)
            return
        with self._lock:
            sent_at = self._sent.pop((reply_to, conn.peer_id), None)
        if sent_at is not None:             # None: a second ACK, or not a message of ours
            self.node.events.put(Event(MESSAGE_ACKED, {"msg_id": reply_to, "peer_id": conn.peer_id,
                                                       "rtt_ms": (now - sent_at) * 1000}))
