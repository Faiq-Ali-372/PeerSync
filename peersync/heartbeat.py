"""Heartbeat: noticing peers that have gone silent (plan P3).

A crashed program closes its sockets, so TCP reports it at once. A frozen program or an
unplugged cable doesn't. So every node PINGs its peers, and a peer that sends nothing at
all for PEER_TIMEOUT_S is marked unreachable. Any frame counts, not only PONG.
"""

import logging
import threading
import time

from peersync.connection import Connection
from peersync.node import Node
from peersync.protocol import BYE, PING, PONG, make_msg

log = logging.getLogger(__name__)


class Heartbeat:

    def __init__(self, node: Node):
        self.node = node
        self._thread = threading.Thread(target=self._loop, name=f"heartbeat-{node.name}", daemon=True)
        node.register_handler(PING, self._on_ping)
        node.register_handler(PONG, self._on_pong)
        node.register_handler(BYE, self._on_bye)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        if self._thread.is_alive():
            self._thread.join(self.node.settings.PING_INTERVAL_S)

    def _loop(self) -> None:
        settings = self.node.settings
        next_ping = time.monotonic()
        while not self.node.stopping.is_set():
            wait = settings.PING_INTERVAL_S
            try:
                now = time.monotonic()
                if now >= next_ping:
                    next_ping = now + settings.PING_INTERVAL_S
                    if not self._paused():
                        # A busy connection is skipped: its traffic already proves we are alive.
                        self.node.broadcast(make_msg(PING), wait=False)
                next_timeout = self.node.check_reachable(settings.PEER_TIMEOUT_S)
                wait = min(next_ping - time.monotonic(), next_timeout)
            except Exception:
                log.exception("heartbeat failed, continuing")
            self.node.stopping.wait(max(wait, 0))

    def _paused(self) -> bool:
        """Test hook: act like a frozen program. It must not PING either, as any frame counts."""
        return self.node.test_hooks is not None and self.node.test_hooks.pause_pong

    def _on_ping(self, conn: Connection, msg: dict, payload: bytes) -> None:
        if not self._paused():
            conn.try_send(make_msg(PONG, reply_to=msg["msg_id"]))

    def _on_pong(self, conn: Connection, msg: dict, payload: bytes) -> None:
        pass                                # receiving it already updated last_seen

    def _on_bye(self, conn: Connection, msg: dict, payload: bytes) -> None:
        conn.close("bye")
