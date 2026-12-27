"""Node: one PeerSync peer (plan §5). Listener, handshakes, peer table and message dispatch.

A node is a server and a client at once: it accepts connections from peers and
opens connections to them. It knows nothing about chat or files. Features plug in
with `attach()` and `register_handler()`, so adding one never changes this file.
"""

import contextlib
import dataclasses
import logging
import queue
import re
import socket
import threading
import time
import uuid
from collections import deque
from pathlib import Path
from typing import Callable, Iterator

from peersync import protocol
from peersync.config import PROTOCOL_VERSION, Settings
from peersync.connection import Connection, close_socket
from peersync.events import PEER_JOINED, PEER_LEFT, PEER_STATUS, Event
from peersync.protocol import ConnectionClosed, DeadlineReader, ProtocolError, make_msg, recv_frame, send_frame
from peersync.test_hooks import TestHooks

log = logging.getLogger(__name__)

ROLES = ("discovery", "heartbeat", "messaging", "files", "chunk_server", "downloads")
_NODE_ID_RE = re.compile(r"[0-9a-f]{32}")


@dataclasses.dataclass
class PeerInfo:
    node_id: str
    name: str
    host: str
    port: int                   # the port the peer listens on, not the connection's source port
    reachable: bool = True
    last_seen: float = dataclasses.field(default_factory=time.monotonic)


class _Refused(Exception):
    """The handshake is well-formed, but this node won't accept it. The peer is told why."""


class _Duplicate(Exception):
    """The tie-break chose another connection to the same peer. Not an error."""


class Node:

    def __init__(self, name: str, port: int, data_dir: str,
                 host: str = "0.0.0.0", upload_limit_bps: float | None = None,
                 settings: Settings = Settings(), test_hooks: TestHooks | None = None):
        if not 1 <= len(name) <= protocol.MAX_NAME_CHARS:
            raise ValueError(f"the name must have 1 to {protocol.MAX_NAME_CHARS} characters")
        self.name = name
        self.host = host
        self.port = port                    # 0 = any free port; the real one is known after start()
        self.data_dir = Path(data_dir)
        self.upload_limit_bps = upload_limit_bps
        self.settings = settings
        self.test_hooks = test_hooks
        self.node_id = uuid.uuid4().hex
        self.events: queue.Queue[Event] = queue.Queue()
        self.stopping = threading.Event()
        # peers_lock protects everything below. Never do network I/O while holding it.
        self.peers_lock = threading.Lock()
        self._peers: dict[str, PeerInfo] = {}
        self._conns: dict[str, Connection] = {}
        self._claims: set[tuple[str, str]] = set()      # (peer, opened_by) of handshakes being completed
        self._left: set[str] = set()                    # peers that said BYE
        self._dialing: set[tuple[str, int]] = set()     # addresses connect() is working on
        self._open: set[Connection] = set()             # includes connections still shutting down
        self._raw_socks: set[socket.socket] = set()     # handshakes and data connections
        self._threads: set[threading.Thread] = set()
        self._handlers: dict[str, Callable] = {}
        self._features: dict[str, object] = {}
        self._join_callbacks: list[Callable[[str], None]] = []
        self._leave_callbacks: list[Callable[[PeerInfo, str], None]] = []
        self._replies: dict[str, deque[dict]] = {}      # replies waiting for a busy connection, per peer
        self._listener: socket.socket | None = None
        self._started = False
        self._stopped = threading.Event()               # set when stop() has finished

    # ------------------------------------------------------------- lifecycle

    def start(self) -> None:
        """Bind the port, start listening and start the attached features."""
        with self.peers_lock:
            if self._started or self.stopping.is_set():
                raise RuntimeError("a Node can be started only once")
            self._started = True
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
                # Windows: without this, a second program could bind the same port.
                listener.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
            else:
                # Elsewhere: allows reusing the port right after a restart.
                listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind((self.host, self.port))
            listener.listen(socket.SOMAXCONN)
        except OSError:
            listener.close()
            with self.peers_lock:
                self._started = False       # the caller may free the port and try again
            raise
        with self.peers_lock:
            stopped = self.stopping.is_set()
            if not stopped:
                self._listener = listener   # from now on, stop() closes it
                self.port = listener.getsockname()[1]
        if stopped:
            listener.close()
            raise RuntimeError("the node was stopped while it was starting")
        self.spawn(self._accept_loop, f"listener-{self.name}")
        for feature in self._features.values():
            if hasattr(feature, "start"):
                feature.start()

    def stop(self) -> None:
        """Say BYE, close every socket and wait for every thread.

        Safe to call twice, also at the same time: the second call waits for the first.
        """
        with self.peers_lock:
            first = not self.stopping.is_set()
            # Set under the lock: after this, no new peer or socket can be added.
            self.stopping.set()
            own_threads = self._threads | {c.reader for c in self._open}
        if first:
            try:
                self._shut_down()
            finally:
                self._stopped.set()
        elif threading.current_thread() not in own_threads:     # those are waited for, so can't wait
            self._stopped.wait(self.settings.LEAVE_WAIT_S + self.settings.HANDSHAKE_TIMEOUT_S)

    def _shut_down(self) -> None:
        if self._listener is not None:
            close_socket(self._listener)    # wakes accept()
        with self.peers_lock:
            conns, raw_socks = list(self._open), list(self._raw_socks)
        # Before stopping the features: this wakes their threads that are connecting or serving.
        for sock in raw_socks:
            close_socket(sock)
        for feature in reversed(list(self._features.values())):
            if hasattr(feature, "stop"):
                feature.stop()
        deadline = time.monotonic() + self.settings.LEAVE_WAIT_S
        # Say BYE, then keep reading until the peer closes. Closing at once while it is still
        # sending would reset the connection, and a reset destroys a BYE it hasn't read yet.
        leaving = [conn for conn in conns if conn.try_send(make_msg(protocol.BYE), last=True)]
        for conn in leaving:
            conn.join(max(0.0, deadline - time.monotonic()))
        for conn in conns:
            conn.close("bye")
        deadline = time.monotonic() + self.settings.HANDSHAKE_TIMEOUT_S
        for conn in conns:
            if not conn.join(max(0.0, deadline - time.monotonic())):
                log.error("the reader for %s did not stop", conn.peer_id)
        # A thread may start another one while we wait: the listener can still hand over a
        # client it had just accepted. So look again until none is left.
        joined = {threading.current_thread()}
        while True:
            with self.peers_lock:
                waiting = self._threads - joined
            if not waiting:
                return
            for thread in waiting:
                thread.join(max(0.0, deadline - time.monotonic()))
                if thread.is_alive():
                    log.error("thread %s did not stop", thread.name)
            joined |= waiting

    def connect(self, host: str, port: int) -> None:
        """Connect to a peer and complete the handshake. Raises OSError if that fails."""
        address = (host, port)
        with self.peers_lock:
            if address in self._dialing or any((p.host, p.port) == address for p in self._peers.values()):
                raise ConnectionError(f"already connected or connecting to {host}:{port}")
            self._dialing.add(address)
        try:
            self._dial(host, port)
        finally:
            with self.peers_lock:
                self._dialing.discard(address)

    def _dial(self, host: str, port: int) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        adopted = False
        try:
            self._track(sock)               # so that stop() can interrupt the connect
            sock.settimeout(self.settings.CONNECT_TIMEOUT_S)
            sock.connect((host, port))
            sock.settimeout(self.settings.HANDSHAKE_TIMEOUT_S)
            send_frame(sock, self._hello())
            self._adopt(sock, self._read_hello(sock), inbound=False)
            adopted = True
        except (_Refused, ConnectionClosed, ProtocolError) as e:
            raise ConnectionError(f"handshake with {host}:{port} failed: {e}") from e
        finally:
            self._untrack(sock)
            if not adopted:
                sock.close()

    @contextlib.contextmanager
    def data_connection(self, node_id: str) -> Iterator[socket.socket]:
        """Open a separate connection to a peer for file data, and close it at the end.

        stop() also closes it, which wakes a thread that is waiting on it.
        """
        with self.peers_lock:
            info = self._peers.get(node_id)
        if info is None:
            raise ConnectionError(f"not connected to peer {node_id!r}")
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            self._track(sock)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            # A large buffer lets TCP keep receiving while we hash and write. Set before connecting.
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, self.settings.SOCKET_BUF_BYTES)
            sock.settimeout(self.settings.CONNECT_TIMEOUT_S)
            try:
                sock.connect((info.host, info.port))
            except OSError as e:
                # A firewall usually lets a peer call us, but blocks our calls to it. So the peer is
                # in the table and offers files, and this is the first moment anyone notices.
                raise ConnectionError(f"can't connect to {info.host}:{info.port} ({e.strerror or e}). "
                                      "Does the firewall there allow Python?") from e
            sock.settimeout(self.settings.HANDSHAKE_TIMEOUT_S)
            send_frame(sock, self._hello("data"))
            yield sock
        finally:
            self._untrack(sock)
            sock.close()

    # ------------------------------------------------------ peers and sending

    def peers(self) -> list[PeerInfo]:
        """A copy of the peer table."""
        with self.peers_lock:
            return [dataclasses.replace(p) for p in self._peers.values()]

    def send_to(self, node_id: str, msg: dict, payload: bytes = b"") -> None:
        """Send to one peer. Raises ConnectionError if it isn't connected or the send fails."""
        failed, error = None, None
        while True:
            with self.peers_lock:
                conn = self._conns.get(node_id)
            if conn is None and failed is None:
                raise ConnectionError(f"not connected to peer {node_id!r}")
            if conn is None or conn is failed:
                raise ConnectionError(f"lost connection to peer {node_id!r}: {error}") from error
            try:
                conn.send(msg, payload)
                return
            except OSError as e:
                failed, error = conn, e     # if the tie-break replaced it, use the new one

    def broadcast(self, msg: dict, wait: bool = True) -> None:
        """Send to every connected peer. A peer that fails is dropped; the others still get it.

        wait=False skips peers whose connection is busy instead of waiting for them.
        """
        with self.peers_lock:
            conns = list(self._conns.values())
        for conn in conns:
            if not wait:
                conn.try_send(msg)
                continue
            try:
                self.send_to(conn.peer_id, msg)
            except ConnectionError as e:
                log.warning("broadcast to %s failed: %s", conn.peer_id, e)

    # Handlers run in a peer's reader thread, which must never wait for a send. If two nodes
    # send to each other at full speed and both readers wait to send a reply, neither reads
    # any more, so neither send can ever finish: a deadlock. A busy connection therefore gets
    # its replies from a separate thread, which exists only as long as replies are waiting.

    def reply(self, conn: Connection, msg: dict) -> None:
        """Answer a message from inside a handler. Never blocks, and the reply is never skipped."""
        if conn.try_send(msg):
            return
        with self.peers_lock:
            waiting = self._replies.get(conn.peer_id)
            if waiting is not None:
                waiting.append(msg)         # the thread for this peer is running and will send it
                return
            self._replies[conn.peer_id] = deque([msg])
        try:
            self.spawn(self._send_replies, f"reply-{conn.peer_id[:8]}", conn.peer_id)
        except RuntimeError:                # no thread left; later replies must not wait for this one
            with self.peers_lock:
                del self._replies[conn.peer_id]
            raise

    def _send_replies(self, peer_id: str) -> None:
        while True:
            with self.peers_lock:
                waiting = self._replies[peer_id]
                if not waiting:
                    del self._replies[peer_id]      # same step as the check, so none is left behind
                    return
                msg = waiting.popleft()
            try:
                self.send_to(peer_id, msg)
            except ConnectionError as e:
                log.info("replies for %s dropped: %s", peer_id, e)
                with self.peers_lock:
                    del self._replies[peer_id]
                return
            except Exception:               # one bad reply must not hold up the ones behind it
                log.exception("a reply to %s could not be sent", peer_id)

    def has_left(self, node_id: str) -> bool:
        """Did this peer say BYE? It never returns: a restarted node gets a new node_id."""
        with self.peers_lock:
            return node_id in self._left

    def check_reachable(self, timeout_s: float) -> float:
        """Mark peers silent for timeout_s as unreachable, and peers heard again as reachable.

        Emits peer_status on each change. Returns the seconds until the next peer could
        time out (infinity if none can), so the heartbeat knows when to look again.
        """
        next_timeout = float("inf")
        with self.peers_lock:               # one step, so a frame can't arrive in the middle
            now = time.monotonic()
            for p in self._peers.values():
                remaining = p.last_seen + timeout_s - now
                if p.reachable != (remaining > 0):
                    p.reachable = remaining > 0
                    self._emit(PEER_STATUS, node_id=p.node_id, reachable=p.reachable, last_seen=p.last_seen)
                if remaining > 0:
                    next_timeout = min(next_timeout, remaining)
        return next_timeout

    # -------------------------------------------------------------- features

    def attach(self, role: str, feature) -> None:
        """Plug in a feature. Must be called before start()."""
        if role not in ROLES:
            raise ValueError(f"unknown role {role!r}; expected one of {ROLES}")
        if role in self._features:
            raise ValueError(f"role {role!r} is already attached")
        if self._listener is not None:
            raise RuntimeError("attach features before start()")
        self._features[role] = feature

    def register_handler(self, msg_type: str, fn: Callable[[Connection, dict, bytes], None]) -> None:
        """Call fn(conn, msg, payload) for every message of this type. One handler per type."""
        if msg_type not in protocol.ALL_TYPES:
            raise ValueError(f"unknown message type {msg_type!r}")
        with self.peers_lock:
            if msg_type in self._handlers:
                raise ValueError(f"{msg_type} already has a handler")
            self._handlers[msg_type] = fn

    def on_join(self, fn: Callable[[str], None]) -> None:
        """Call fn(node_id) after each peer joins. It may send, and it runs outside the lock."""
        self._join_callbacks.append(fn)

    def on_leave(self, fn: Callable[[PeerInfo, str], None]) -> None:
        """Call fn(peer, reason) after each peer leaves, outside the lock. Not while the node stops."""
        self._leave_callbacks.append(fn)

    def _run_callbacks(self, callbacks: list[Callable], *args) -> None:
        for fn in callbacks:
            try:
                fn(*args)
            except Exception:
                log.exception("a join or leave callback failed")

    def _feature(self, role: str):
        try:
            return self._features[role]
        except KeyError:
            raise NotImplementedError(f"the {role!r} feature is not attached") from None

    def send_broadcast(self, text: str) -> str:
        return self._feature("messaging").send_broadcast(text)

    def send_private(self, node_id: str, text: str) -> str:
        return self._feature("messaging").send_private(node_id, text)

    def share_file(self, path: str) -> str:
        return self._feature("files").share(path)

    def shared_files(self) -> list:
        return self._feature("files").shared_files()

    def remote_files(self) -> list:
        return self._feature("files").remote_files()

    def download(self, file_id: str) -> str:
        return self._feature("downloads").download(file_id)

    def transfers(self) -> list:
        return self._feature("downloads").transfers()

    # ----------------------------------------------- listening and handshakes

    def _accept_loop(self) -> None:
        while not self.stopping.is_set():
            try:
                sock, addr = self._listener.accept()
            except OSError as e:
                if self.stopping.is_set():
                    return
                if self._listener.fileno() == -1:
                    # It will never work again. Trying on would only burn a whole CPU core.
                    log.error("the listening socket is closed, no new peers can connect: %s", e)
                    return
                # For example, the client vanished before we accepted it. Keep listening.
                log.warning("accept failed: %s", e)
                continue
            # One thread per handshake, so a silent client never blocks accept().
            try:
                self.spawn(self._handle_inbound, f"handshake-{addr[1]}", sock, addr)
            except RuntimeError as e:       # the system has no thread left; it may have one later
                log.error("no thread for the connection from %s, closing: %s", addr, e)
                sock.close()

    def _handle_inbound(self, sock: socket.socket, addr) -> None:
        adopted, hello = False, None
        try:
            self._track(sock)
            hello = self._read_hello(sock)
            if hello["kind"] == "data":
                self._serve_data(sock, hello)
                return
            sock.settimeout(self.settings.HANDSHAKE_TIMEOUT_S)
            self._claim(hello["node_id"])
            try:
                # Sent even if the tie-break then drops this connection: the other side
                # needs to know who we are to recognise the duplicate too.
                send_frame(sock, self._hello())
            except OSError:
                self._release(hello["node_id"])
                raise
            self._adopt(sock, hello, inbound=True)
            adopted = True
        except _Duplicate:
            log.info("closed duplicate connection from %s", addr)
            self._check_connection(hello["node_id"])
        except _Refused as e:
            log.warning("refused connection from %s: %s", addr, e)
            self._send_error(sock, str(e))
            if hello is not None:
                self._check_connection(hello["node_id"])
        except (ConnectionClosed, ProtocolError, OSError) as e:
            log.warning("handshake with %s failed: %s", addr, e)
        except Exception:
            log.exception("connection from %s failed", addr)
        finally:
            self._untrack(sock)
            if not adopted:
                sock.close()

    def _check_connection(self, node_id: str) -> None:
        """A peer dials us although it is connected. Has it perhaps lost that connection?

        When its network fails for a moment, only its own side may notice. If it no longer knows
        the connection, its computer answers this PING with a reset, and our side ends as well.
        Without this we would find out only at the next PING, and refuse the peer until then.
        """
        with self.peers_lock:
            conn = self._conns.get(node_id)
        if conn is not None:
            conn.try_send(make_msg(protocol.PING))

    def _hello(self, kind: str = "control") -> dict:
        return make_msg(protocol.HELLO, node_id=self.node_id, name=self.name,
                        listen_port=self.port, kind=kind, version=PROTOCOL_VERSION)

    def _read_hello(self, sock: socket.socket) -> dict:
        """Read and check the first frame of a connection."""
        msg, _ = recv_frame(DeadlineReader(sock, self.settings.HANDSHAKE_TIMEOUT_S))
        if msg["type"] == protocol.ERROR:
            raise ProtocolError(f"peer refused: {msg.get('reason')!r}")
        if msg["type"] != protocol.HELLO:
            raise ProtocolError(f"first frame must be HELLO, got {msg['type']!r}")
        # type() rather than isinstance(): JSON true would otherwise count as version 1.
        if type(msg.get("version")) is not int or msg["version"] != PROTOCOL_VERSION:
            raise _Refused(f"protocol version {msg.get('version')!r} is not supported")
        node_id, name, port = msg.get("node_id"), msg.get("name"), msg.get("listen_port")
        if not isinstance(node_id, str) or not _NODE_ID_RE.fullmatch(node_id):
            raise _Refused("invalid node_id")
        if not isinstance(name, str) or not 1 <= len(name) <= protocol.MAX_NAME_CHARS:
            raise _Refused("invalid name")
        if type(port) is not int or not 1 <= port <= 65535:
            raise _Refused("invalid listen_port")
        if msg.get("kind") not in ("control", "data"):
            raise _Refused("invalid connection kind")
        return msg

    def _serve_data(self, sock: socket.socket, hello: dict) -> None:
        server = self._features.get("chunk_server")
        if server is None:
            raise _Refused("this node does not serve files")
        sock.settimeout(None)
        server.handle_data_connection(sock, hello)

    def _send_error(self, sock: socket.socket, reason: str) -> None:
        try:
            sock.settimeout(self.settings.HANDSHAKE_TIMEOUT_S)
            send_frame(sock, make_msg(protocol.ERROR, reason=reason))
        except OSError:
            pass                            # the peer has already gone

    # ------------------------------------------------------------ peer table

    # If A and B dial each other at the same moment, there are two connections and one must
    # go. Both sides apply the same rule without talking about it: keep the connection opened
    # by the node with the smaller node_id. Only that node ends the other connection, and only
    # once the kept one works on both sides, so neither side ever sees its peer "leave".

    def _claim(self, node_id: str) -> None:
        """Announce an incoming connection from this peer, before replying to its HELLO.

        The check and the claim happen under one lock, so two connections opened by the
        same peer can't both pass.
        """
        with self.peers_lock:
            self._check_new(node_id, opened_by=node_id)
            self._claims.add((node_id, node_id))

    def _release(self, node_id: str) -> None:
        """Undo a claim whose handshake failed."""
        with self.peers_lock:
            self._claims.discard((node_id, node_id))
            gone = self._drop_if_gone(node_id, "error")
        if gone:
            self._run_callbacks(self._leave_callbacks, *gone)

    def _check_new(self, node_id: str, opened_by: str) -> None:
        if self.stopping.is_set():
            raise _Refused("node is stopping")
        if node_id == self.node_id:
            raise _Refused("this is a connection to myself")
        current = self._conns.get(node_id)
        if (node_id, opened_by) in self._claims or (current and current.opened_by == opened_by):
            raise _Refused("already connected")

    def _has_other(self, node_id: str, opened_by: str) -> bool:
        """Is there a connection with this peer, finished or not, opened by the other side?"""
        other = self.node_id if opened_by == node_id else node_id
        current = self._conns.get(node_id)
        return (node_id, other) in self._claims or (current is not None and current.opened_by == other)

    def _adopt(self, sock: socket.socket, hello: dict, inbound: bool) -> None:
        """Turn a finished handshake into a connected peer."""
        node_id = hello["node_id"]
        opened_by = node_id if inbound else self.node_id
        try:
            info = PeerInfo(node_id, hello["name"], sock.getpeername()[0], hello["listen_port"])
            conn = Connection(sock, "control", node_id, self._dispatch, self._connection_closed, opened_by)
        except OSError:
            if inbound:
                self._release(node_id)
            raise
        joined, replaced, ghosts = False, None, []
        with self.peers_lock:
            if inbound:
                self._claims.discard((node_id, node_id))
            self._check_new(node_id, opened_by)
            loses = opened_by != min(node_id, self.node_id) and self._has_other(node_id, opened_by)
            if loses and inbound:
                raise _Duplicate()
            self._open = {c for c in self._open if not c.finished} | {conn}
            # Same step: stop() cuts off unfinished handshakes, but says BYE to peers.
            self._raw_socks.discard(sock)
            if not loses:
                replaced = self._conns.get(node_id)
                self._conns[node_id] = conn
                joined = node_id not in self._peers
            if joined:
                self._peers[node_id] = info
                # Emitted under the lock, so peer_left can never come before peer_joined.
                self._emit(PEER_JOINED, node_id=node_id, name=info.name, host=info.host, port=info.port)
                # One address has one owner: an older entry is a node that died and restarted.
                ghosts = [c for i, c in self._conns.items()
                          if i != node_id and (self._peers[i].host, self._peers[i].port) == (info.host, info.port)]
        # If this connection loses the tie-break, it only reads until the peer closes it.
        conn.start()
        if replaced is not None:
            if inbound:
                replaced.try_send(make_msg(protocol.PING))      # ends it if it is dead; see _check_connection
            else:
                replaced.finish_sending()
        for ghost in ghosts:
            ghost.close()
        if joined:
            self._run_callbacks(self._join_callbacks, node_id)

    def _connection_closed(self, conn: Connection) -> None:
        with self.peers_lock:
            if self._conns.get(conn.peer_id) is not conn:
                return
            del self._conns[conn.peer_id]
            gone = self._drop_if_gone(conn.peer_id, conn.close_reason)
            if gone is None:
                return
            leftovers = [c for c in self._open if c.peer_id == conn.peer_id and c is not conn]
        for other in leftovers:             # duplicates that were still finishing
            other.close()
        if not self.stopping.is_set():
            self._run_callbacks(self._leave_callbacks, *gone)

    def _drop_if_gone(self, node_id: str, reason: str) -> tuple[PeerInfo, str] | None:
        """Remove a peer that has no connection and none about to be completed. Returns it with the reason."""
        if node_id not in self._peers or node_id in self._conns or (node_id, node_id) in self._claims:
            return None
        info = self._peers.pop(node_id)
        if reason == "bye":
            self._left.add(node_id)
        if reason == "error" and not info.reachable:
            reason = "timeout"              # it had gone silent before the connection broke
        if not self.stopping.is_set():
            self._emit(PEER_LEFT, node_id=node_id, name=info.name, reason=reason)
        return info, reason

    def _dispatch(self, conn: Connection, msg: dict, payload: bytearray) -> None:
        """Runs in the peer's reader thread. A failing handler must not kill that thread."""
        with self.peers_lock:
            info = self._peers.get(conn.peer_id)
            if info is not None:
                info.last_seen = time.monotonic()       # any frame proves the peer is alive
        handler = self._handlers.get(msg["type"])
        if handler is None:
            log.warning("ignored message of type %r from %s", msg["type"], conn.peer_id)
            return
        try:
            handler(conn, msg, payload)
        except Exception:
            log.exception("handler for %s failed", msg["type"])

    # --------------------------------------------------------------- helpers

    def _emit(self, kind: str, **data) -> None:
        self.events.put(Event(kind, data))

    def spawn(self, target: Callable, name: str, *args) -> threading.Thread:
        """Run target(*args) in a thread that stop() waits for. Returns the running thread."""
        thread = threading.Thread(target=target, name=name, args=args, daemon=True)
        with self.peers_lock:
            if not self.stopping.is_set():  # stop() must still see every thread
                self._threads = {t for t in self._threads if t.is_alive()}
            thread.start()
            self._threads.add(thread)
        return thread

    def _track(self, sock: socket.socket) -> None:
        with self.peers_lock:
            if self.stopping.is_set():
                raise ConnectionClosed("node is stopping")
            self._raw_socks.add(sock)

    def _untrack(self, sock: socket.socket) -> None:
        with self.peers_lock:
            self._raw_socks.discard(sock)
