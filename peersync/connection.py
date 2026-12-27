"""Connection: one control connection to a peer (plan §3, §7).

It owns the socket, the lock that keeps frames from different threads from mixing,
and the reader thread that passes each received frame to `on_frame`.

Waking a blocked thread: on Windows only `close()` wakes a thread that is waiting in
recv or send; on Linux only `shutdown()` does. `close_socket()` does both, so
stopping never has to wait for a peer that is silent or not reading.
"""

import logging
import select
import socket
import threading
import time
from typing import Callable

from peersync.protocol import ConnectionClosed, ProtocolError, recv_frame, send_frame

log = logging.getLogger(__name__)


def close_socket(sock: socket.socket) -> None:
    """Close a socket and wake any thread blocked on it. Safe to call twice."""
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass                                # not connected, or already closed
    sock.close()


class Connection:

    def __init__(self, sock: socket.socket, kind: str, peer_id: str,
                 on_frame: Callable[["Connection", dict, bytearray], None],
                 on_close: Callable[["Connection"], None], opened_by: str = ""):
        self.sock = sock
        self.kind = kind
        self.peer_id = peer_id
        self.opened_by = opened_by         # node_id of the side that dialled (for the tie-break)
        self.send_lock = threading.Lock()
        self.close_reason = "error"        # why it ended: "bye", "timeout" or "error" (plan §6)
        self.reader: threading.Thread | None = None
        self._on_frame = on_frame
        self._on_close = on_close
        self._state_lock = threading.Lock()
        self._closed = False
        self._start_done = threading.Event()
        self._sending_done = False         # protected by send_lock
        # Without this, TCP may hold back a small message to merge it with later ones.
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        sock.settimeout(None)

    def start(self) -> None:
        """Start the reader thread (does nothing if the connection was already closed).

        If the system has no thread left, closes the connection: nobody would ever read it.
        """
        failed = False
        with self._state_lock:
            if not self._closed:
                reader = threading.Thread(
                    target=self._read_loop, name=f"reader-{self.peer_id[:8]}", daemon=True)
                try:
                    reader.start()
                    # Set only once it runs: another thread may join it, and joining an
                    # unstarted thread fails.
                    self.reader = reader
                except RuntimeError as e:
                    log.error("no thread for the connection to %s, closing: %s", self.peer_id, e)
                    failed = True
        self._start_done.set()
        if failed:
            self.close()

    def join(self, timeout: float) -> bool:
        """Wait until the reader thread has ended. Returns whether it has."""
        deadline = time.monotonic() + timeout
        # A peer that has just joined may be in the table a moment before start() runs.
        if not self._start_done.wait(timeout):
            return False
        if self.reader is None or self.reader is threading.current_thread():
            return True
        self.reader.join(max(0.0, deadline - time.monotonic()))
        return not self.reader.is_alive()

    def send(self, msg: dict, payload: bytes = b"") -> None:
        """Send one frame. If the socket fails, close the connection and raise OSError."""
        try:
            with self.send_lock:
                replaced = self._sending_done
                if not replaced:
                    send_frame(self.sock, msg, payload)
        except OSError:
            self.close()
            raise
        if replaced:
            raise ConnectionError("this connection was replaced by another one")

    def try_send(self, msg: dict, last: bool = False) -> bool:
        """Send a small frame only if that won't block. Returns whether it was sent.

        last=True also ends our side, as finish_sending() does.

        Used for PING, PONG and BYE. A peer that stopped reading must not block the
        heartbeat, a reader thread or stop(). Two readers blocked in a send, each waiting
        for the other to read, would be a deadlock across two computers.
        """
        if not self.send_lock.acquire(blocking=False):
            return False
        try:
            if self._sending_done or not select.select([], [self.sock], [], 0)[1]:
                return False
            send_frame(self.sock, msg)
            if last:
                self._end_sending()
            return True
        except (OSError, ValueError):       # ValueError: the socket is already closed
            return False
        finally:
            self.send_lock.release()

    def finish_sending(self) -> None:
        """Send nothing more, but keep reading until the peer closes its side.

        Ends a duplicate connection without losing frames that are still on their way.
        """
        with self.send_lock:                # never cut a frame in half
            self._end_sending()

    def _end_sending(self) -> None:
        self._sending_done = True
        try:
            self.sock.shutdown(socket.SHUT_WR)
        except OSError:
            pass                            # already closed

    def close(self, reason: str = "error") -> None:
        """End the connection. Safe to call many times and from any thread; the first reason wins."""
        with self._state_lock:
            if self._closed:
                return
            self._closed = True
            self.close_reason = reason
        close_socket(self.sock)
        self._on_close(self)

    @property
    def socket_open(self) -> bool:
        return self.sock.fileno() != -1

    @property
    def finished(self) -> bool:
        """Socket closed and reader thread ended: nothing left to clean up."""
        return not self.socket_open and (self.reader is None or not self.reader.is_alive())

    def _read_loop(self) -> None:
        # start() sets this too, but maybe only after we have handled a frame. stop() must
        # already know this thread then, or a handler that calls stop() would wait for itself.
        self.reader = threading.current_thread()
        try:
            while True:
                msg, payload = recv_frame(self.sock)
                self._on_frame(self, msg, payload)
        except (ConnectionClosed, OSError) as e:
            log.info("connection to %s ended: %s", self.peer_id, e)
        except ProtocolError as e:
            log.warning("invalid data from %s, closing: %s", self.peer_id, e)
        except Exception:
            log.exception("reader for %s failed, closing", self.peer_id)
        finally:
            self.close()
