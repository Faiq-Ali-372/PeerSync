"""ChunkServer: answers MANIFEST_REQUEST and CHUNK_REQUEST on data connections (plan §4, P6).

Each data connection has its own thread, so a slow downloader never holds up another one.
Only files in the FileStore are served. A request names a file by its ID, never by a path,
so no request can reach any other file on the disk.
"""

import logging
import os
import random
import socket
import time

from peersync.file_store import FileStore, SharedFile
from peersync.manifest import chunk_range
from peersync.node import Node
from peersync.protocol import (CHUNK_DATA, CHUNK_ERROR, CHUNK_REQUEST, ERROR, MANIFEST, MANIFEST_REQUEST,
                               ConnectionClosed, ProtocolError, make_msg, recv_frame, send_frame)
from peersync.rate_limit import TokenBucket

log = logging.getLogger(__name__)


class ChunkServer:

    def __init__(self, node: Node, files: FileStore):
        self.node = node
        self.files = files
        # One bucket for all connections: it limits what the whole node uploads.
        rate, settings = node.upload_limit_bps, node.settings
        self._bucket = TokenBucket(rate, (rate or 1) * settings.UPLOAD_BURST_S, node.stopping)
        if rate is not None and rate * settings.CHUNK_TIMEOUT_S <= settings.CHUNK_SIZE:
            log.warning("the upload limit is too low: one chunk takes longer than CHUNK_TIMEOUT_S (%s s), "
                        "so other nodes will give up on us", settings.CHUNK_TIMEOUT_S)
        self._random = random.Random(node.test_hooks.seed if node.test_hooks else None)     # for a test hook

    def handle_data_connection(self, sock: socket.socket, hello: dict) -> None:
        """Answer requests until the downloader closes. Runs in this connection's own thread."""
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, self.node.settings.SOCKET_BUF_BYTES)
        sock.settimeout(self.node.settings.PEER_TIMEOUT_S)
        answered = 0                        # chunk requests
        try:
            while not self.node.stopping.is_set():
                self._wait_for_request(sock, hello["node_id"])
                msg, _ = recv_frame(sock)
                if msg["type"] == CHUNK_REQUEST:
                    self._fail_on_purpose(answered)
                    answered += 1
                reply, payload = self._answer(msg)
                self._bucket.consume(len(payload))
                send_frame(sock, reply, payload)
        except (ConnectionClosed, OSError) as e:
            log.info("data connection from %s ended: %s", hello["name"], e)
        except ProtocolError as e:
            log.warning("invalid data from %s, closing: %s", hello["name"], e)

    def _wait_for_request(self, sock: socket.socket, node_id: str) -> None:
        """Wait as long as the downloader is alive, even if it is busy hashing or writing.

        One that vanished without closing must not keep this thread for ever. The heartbeat
        on the control connection knows the difference.
        """
        while True:
            try:
                sock.recv(1, socket.MSG_PEEK)       # waits for data, but leaves it for recv_frame
                return
            except TimeoutError:
                if not any(p.node_id == node_id and p.reachable for p in self.node.peers()):
                    raise

    def _answer(self, msg: dict) -> tuple[dict, bytes]:
        if msg["type"] == MANIFEST_REQUEST:
            return self._manifest(msg), b""
        if msg["type"] == CHUNK_REQUEST:
            return self._chunk(msg)
        return make_msg(ERROR, reason=f"unexpected message type {msg['type']!r}"), b""

    def _find(self, msg: dict) -> SharedFile | None:
        file_id = msg.get("file_id")
        return self.files.find_shared(file_id) if isinstance(file_id, str) else None

    def _manifest(self, msg: dict) -> dict:
        shared = self._find(msg)
        if shared is None:
            return make_msg(ERROR, reason="unknown file")
        m = shared.manifest
        return make_msg(MANIFEST, file_id=m.file_id, name=m.name, size=m.size, chunk_size=m.chunk_size,
                        file_sha256=m.file_sha256, chunk_hashes=m.chunk_hashes)

    def _chunk(self, msg: dict) -> tuple[dict, bytes]:
        index = msg.get("index")
        shared = self._find(msg)
        if shared is None:
            return self._refuse(msg, "unknown file")
        if type(index) is not int or not 0 <= index < shared.manifest.num_chunks:
            return self._refuse(msg, "no such chunk")
        try:
            data = self._read(shared, index)
        except OSError as e:
            log.warning("could not read %s: %s", shared.path, e)
            return self._refuse(msg, "file can't be read")
        if data is None:
            return self._refuse(msg, "file changed")
        return self._apply_hooks(make_msg(CHUNK_DATA, file_id=shared.manifest.file_id, index=index), data)

    def _refuse(self, msg: dict, reason: str) -> tuple[dict, bytes]:
        return make_msg(CHUNK_ERROR, file_id=msg.get("file_id"), index=msg.get("index"), reason=reason), b""

    def _read(self, shared: SharedFile, index: int) -> bytes | None:
        """Read one chunk, or return None if the file is no longer the one that was shared."""
        offset, length = chunk_range(shared.manifest, index)
        with open(shared.path, "rb", buffering=0) as f:
            # Asks the open file, not the path: the path could point to another file by now.
            info = os.fstat(f.fileno())
            if (info.st_size, info.st_mtime_ns) != (shared.manifest.size, shared.mtime_ns):
                return None
            f.seek(offset)
            data = f.read(length)
        return data if len(data) == length else None

    def _fail_on_purpose(self, answered: int) -> None:
        """Test hooks: lose the connection, or go silent (plan §11). Off in normal runs."""
        hooks = self.node.test_hooks
        if hooks is None:
            return
        if hooks.drop_connection_after_n_chunks is not None and answered >= hooks.drop_connection_after_n_chunks:
            raise ConnectionClosed("dropped by a test hook")
        if hooks.freeze_after_n_chunks is not None and answered >= hooks.freeze_after_n_chunks:
            while not self.node.stopping.is_set():
                if hooks.unfreeze.wait(self.node.settings.PING_INTERVAL_S):
                    return                  # the answer is sent after all, but late

    def _apply_hooks(self, msg: dict, data: bytes) -> tuple[dict, bytes]:
        """Test hooks: send a late or bad chunk on purpose (plan §11). Off in normal runs."""
        hooks = self.node.test_hooks
        if hooks is None:
            return msg, data
        if hooks.delay_per_chunk_s:
            time.sleep(hooks.delay_per_chunk_s)
        if msg["index"] in hooks.corrupt_chunk_indices or self._random.random() < hooks.corrupt_probability:
            data = bytes([data[0] ^ 1]) + data[1:]
        if hooks.wrong_length > 0:
            data += bytes(hooks.wrong_length)
        elif hooks.wrong_length < 0:
            data = data[:hooks.wrong_length]
        if hooks.wrong_index:
            msg["index"] += 1
        return msg, data
