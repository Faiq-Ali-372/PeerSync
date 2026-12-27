"""Discovery: finding the other peers (plan §4, P3).

A node needs the address of only one peer. Whenever two nodes connect, each tells the
other which peers it knows (PEER_LIST), and each connects to those it is missing. Both
sides send a list, so two separate groups also merge into one full mesh.

A peer that is lost without a BYE may only have lost its network for a moment, so it is
dialled again a few times.
"""

import ipaddress
import logging
import re
import threading

from peersync.connection import Connection
from peersync.node import Node, PeerInfo
from peersync.protocol import PEER_LIST, make_msg

log = logging.getLogger(__name__)

_NODE_ID_RE = re.compile(r"[0-9a-f]{32}")


class Discovery:

    def __init__(self, node: Node):
        self.node = node
        self._lock = threading.Lock()
        self._dials: dict[tuple[str, int], threading.Thread] = {}
        node.on_join(self._send_peers)
        node.on_leave(self._on_leave)
        node.register_handler(PEER_LIST, self._on_peer_list)

    def stop(self) -> None:
        """Wait for connection attempts; the node has already closed their sockets."""
        with self._lock:
            threads = list(self._dials.values())
        for thread in threads:
            thread.join(self.node.settings.CONNECT_TIMEOUT_S)

    def _send_peers(self, node_id: str) -> None:
        """A peer has just joined: tell it who else is here."""
        peers = [{"node_id": p.node_id, "name": p.name, "host": p.host, "port": p.port}
                 for p in self.node.peers() if p.node_id != node_id]
        try:
            self.node.send_to(node_id, make_msg(PEER_LIST, peers=peers))
        except ConnectionError as e:
            log.info("could not send the peer list: %s", e)

    def _on_peer_list(self, conn: Connection, msg: dict, payload: bytes) -> None:
        peers = msg.get("peers")
        if not isinstance(peers, list):
            log.warning("ignored a PEER_LIST without a list from %s", conn.peer_id)
            return
        # Without a limit, one bad message could make this node open thousands of connections.
        limit = self.node.settings.MAX_PEERS
        if len(peers) > limit:
            log.warning("PEER_LIST from %s has %d entries; using %d", conn.peer_id, len(peers), limit)
        known = {p.node_id for p in self.node.peers()} | {self.node.node_id}
        sender_host = conn.sock.getpeername()[0]
        for entry in peers[:limit]:
            if not valid_entry(entry):
                log.warning("ignored a bad PEER_LIST entry from %s: %.200r", conn.peer_id, entry)
            elif entry["node_id"] not in known:
                self._start_dial(entry["node_id"], real_host(entry["host"], sender_host), entry["port"])

    def _start_dial(self, node_id: str, host: str, port: int) -> None:
        """Connect in a separate thread: a dead address can take seconds, and this is a reader."""
        with self._lock:
            if self.node.stopping.is_set() or (host, port) in self._dials:
                return
            if len(self._dials) >= self.node.settings.MAX_PEERS:
                return
            thread = threading.Thread(target=self._dial, args=(node_id, host, port), name=f"dial-{host}:{port}", daemon=True)
            thread.start()                  # first, because it can fail; _dial() needs the lock to finish
            self._dials[host, port] = thread

    def _dial(self, node_id: str, host: str, port: int) -> None:
        try:
            # A list can be out of date: this peer may have left while the list was on its way.
            if not self.node.has_left(node_id):
                self.node.connect(host, port)
        except OSError as e:
            log.info("could not connect to %s:%s: %s", host, port, e)
        except Exception:
            log.exception("connecting to %s:%s failed", host, port)
        finally:
            with self._lock:
                del self._dials[host, port]

    def _on_leave(self, peer: PeerInfo, reason: str) -> None:
        if reason != "bye":
            self.node.spawn(self._reconnect, f"reconnect-{peer.node_id[:8]}", peer)

    def _reconnect(self, peer: PeerInfo) -> None:
        """Dial a lost peer again. It does the same with us; the tie-break keeps one connection.

        The pauses double each time: a short failure is repaired quickly, and a computer that is
        switched off isn't bothered for long.
        """
        settings = self.node.settings
        for attempt in range(settings.RECONNECT_TRIES):
            if self.node.stopping.wait(settings.RECONNECT_WAIT_S * 2 ** attempt) or self._is_back(peer):
                return
            try:
                self.node.connect(peer.host, peer.port)
                return
            except OSError as e:
                log.info("attempt %d to reconnect to %s failed: %s", attempt + 1, peer.name, e)

    def _is_back(self, peer: PeerInfo) -> bool:
        """It dialled us, it said goodbye on another connection, or a restarted node has its address."""
        return self.node.has_left(peer.node_id) or any(
            p.node_id == peer.node_id or (p.host, p.port) == (peer.host, peer.port) for p in self.node.peers())


def valid_entry(entry) -> bool:
    """Is this PEER_LIST entry safe to use? It comes from the network, so check everything."""
    if not isinstance(entry, dict):
        return False
    node_id, host, port = entry.get("node_id"), entry.get("host"), entry.get("port")
    if not isinstance(node_id, str) or not _NODE_ID_RE.fullmatch(node_id):
        return False
    if type(port) is not int or not 1 <= port <= 65535:
        return False
    if not isinstance(host, str):
        return False
    try:
        address = ipaddress.IPv4Address(host)
    except ValueError:
        return False
    return not (address.is_unspecified or address.is_multicast)


def real_host(host: str, sender_host: str) -> str:
    """127.0.0.1 means "the sender's own computer", so from another computer use its address."""
    return sender_host if ipaddress.IPv4Address(host).is_loopback else host
