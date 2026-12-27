"""FileStore: which files this node shares, and which files its peers have (plan §4, P5).

Peers learn about a file through FILE_ANNOUNCE, sent when it is shared and to every peer
that joins later. WHO_HAS asks everyone; those who share the file answer HAVE.
"""

import dataclasses
import logging
import os
import re
import threading
from concurrent.futures import Future
from dataclasses import dataclass
from pathlib import Path

from peersync.connection import Connection
from peersync.events import FILE_AVAILABLE, Event
from peersync.manifest import MAX_CHUNKS, Manifest, build_manifest, count_chunks
from peersync.node import Node
from peersync.protocol import FILE_ANNOUNCE, HAVE, MAX_PAYLOAD_BYTES, WHO_HAS, make_msg

log = logging.getLogger(__name__)

_FILE_ID_RE = re.compile(r"[0-9a-f]{64}")
_MAX_NAME = 255                             # the longest file name Windows, Linux and macOS allow
_MAX_SIZE = MAX_CHUNKS * MAX_PAYLOAD_BYTES   # a larger file can't have a valid chunk list


@dataclass(frozen=True)
class SharedFile:
    manifest: Manifest
    path: Path
    mtime_ns: int                           # with manifest.size: shows whether the file has changed

    def is_unchanged(self) -> bool:
        """Is the file still there, as it was when it was shared? If not, it can't be served."""
        try:
            info = self.path.stat()
        except OSError:                     # deleted, or its disk is gone
            return False
        return (info.st_size, info.st_mtime_ns) == (self.manifest.size, self.mtime_ns)


@dataclass
class RemoteFile:
    file_id: str
    name: str
    size: int
    holders: set[str]


@dataclass
class _Search:
    """A WHO_HAS question that is waiting for answers."""
    asked: set[str]
    answered: set[str] = dataclasses.field(default_factory=set)
    complete: threading.Event = dataclasses.field(default_factory=threading.Event)


class FileStore:

    def __init__(self, node: Node):
        self.node = node
        self.lock = threading.Lock()                    # protects the tables below
        self._shared: dict[str, SharedFile] = {}
        self._remote: dict[str, RemoteFile] = {}
        # Which connection told us that a peer has a file: (file_id, peer) -> connection. A peer that
        # comes back after a network failure has a new one, and its files are news again.
        self._announced_on: dict[tuple[str, str], Connection] = {}
        self._searches: dict[str, _Search] = {}         # file_id -> running search
        node.on_join(self._announce_all)
        node.register_handler(FILE_ANNOUNCE, self._on_file)
        node.register_handler(HAVE, self._on_file)
        node.register_handler(WHO_HAS, self._on_who_has)

    def start(self) -> None:
        (self.node.data_dir / "shared").mkdir(parents=True, exist_ok=True)
        self.node.spawn(self._share_folders, "share-folder")

    def stop(self) -> None:
        with self.lock:
            searches = list(self._searches.values())
        for search in searches:
            search.complete.set()                       # wakes find_sources()

    # ---------------------------------------------------------------- sharing

    def share(self, path: str | os.PathLike) -> str:
        """Share a file and return its file_id. Waits until the file has been hashed.

        The hashing runs in a thread of the node, so stop() can cancel it and wait for it.
        A GUI must not call this from its main thread: a large file takes seconds.
        """
        if not str(path).strip():
            raise ValueError("no file name given")
        path = Path(path).resolve()
        if not path.exists():
            raise FileNotFoundError(f"file not found: {path}")
        if not path.is_file():
            raise ValueError(f"not a file: {path}")
        result: Future[str] = Future()

        def run() -> None:
            try:
                result.set_result(self._share(path))
            except BaseException as e:      # passed on to the caller, who is waiting for it
                result.set_exception(e)

        self.node.spawn(run, f"hash-{path.name}")
        return result.result()

    def _share(self, path: Path) -> str:
        before, chunk_size = path.stat(), self.node.settings.CHUNK_SIZE
        if count_chunks(before.st_size, chunk_size) > MAX_CHUNKS:
            raise ValueError(f"file too large to share: the limit is {MAX_CHUNKS * chunk_size / 1e9:.1f} GB")
        manifest = build_manifest(path, chunk_size, self.node.stopping)
        after = path.stat()
        if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns) or after.st_size != manifest.size:
            raise OSError(f"the file changed while it was being read: {path}")
        self._add(SharedFile(manifest, path, after.st_mtime_ns))
        return manifest.file_id

    def add_verified(self, manifest: Manifest, path: Path) -> None:
        """Share a finished download. It was just checked, so it isn't hashed again."""
        manifest = dataclasses.replace(manifest, name=path.name)
        self._add(SharedFile(manifest, path.resolve(), path.stat().st_mtime_ns))

    def _add(self, shared: SharedFile) -> None:
        file_id, path = shared.manifest.file_id, shared.path
        with self.lock:
            is_new = file_id not in self._shared
            # A changed file gets a new ID. Its old entry can't be served any more.
            for old_id in [i for i, f in self._shared.items() if f.path == path and i != file_id]:
                del self._shared[old_id]
            self._shared[file_id] = shared
        # Added to the table first, then announced. A peer joining in between hears of the
        # file twice, which is harmless. The other way round it might never hear of it.
        if is_new:
            self.node.broadcast(self._describe(FILE_ANNOUNCE, shared.manifest))

    def _share_folders(self) -> None:
        """At startup: share what the user put in shared/, and earlier downloads."""
        paths = sorted((self.node.data_dir / "shared").iterdir())
        downloads = self.node.data_dir / "downloads"
        if downloads.is_dir():              # a .part file there is an unfinished download
            paths += sorted(p for p in downloads.iterdir() if p.suffix != ".part")
        for path in paths:
            if self.node.stopping.is_set():
                return
            try:
                if path.is_file():
                    self._share(path.resolve())
            except (OSError, ValueError) as e:
                log.warning("could not share %s: %s", path, e)

    def _describe(self, msg_type: str, manifest: Manifest) -> dict:
        return make_msg(msg_type, file_id=manifest.file_id, name=manifest.name, size=manifest.size)

    def _announce_all(self, node_id: str) -> None:
        for shared in self.shared_files():
            if not shared.is_unchanged():
                continue
            try:
                self.node.send_to(node_id, self._describe(FILE_ANNOUNCE, shared.manifest))
            except ConnectionError as e:
                log.info("could not announce files: %s", e)
                return

    # ----------------------------------------------------------------- tables

    def shared_files(self) -> list[SharedFile]:
        with self.lock:
            return list(self._shared.values())

    def find_shared(self, file_id: str) -> SharedFile | None:
        with self.lock:
            return self._shared.get(file_id)

    def find_sources(self, file_id: str) -> list[str]:
        """Ask every peer WHO_HAS this file, and return the peers that answer HAVE.

        Announcements could be out of date. A peer that answers now is alive and has the file.
        Only holders answer, so this waits WHO_HAS_WAIT_S, or less if every peer has answered.
        Only one search per file runs at a time, because only one download per file does.
        """
        search = _Search({p.node_id for p in self.node.peers()})
        if not search.asked:
            return []
        with self.lock:
            self._searches[file_id] = search            # before asking: answers can come at once
        try:
            self.node.broadcast(make_msg(WHO_HAS, file_id=file_id))
            search.complete.wait(self.node.settings.WHO_HAS_WAIT_S)
        finally:
            with self.lock:
                del self._searches[file_id]
                answered = set(search.answered)
        return sorted(answered)

    def remote_files(self) -> list[RemoteFile]:
        """Files that at least one connected peer has. Returns copies."""
        with self.lock:
            files = [RemoteFile(f.file_id, f.name, f.size, set(f.holders)) for f in self._remote.values()]
        # Holders that left are filtered out here, not deleted when they leave. A message still
        # being handled in another thread could add them again just after the deletion.
        connected = {p.node_id for p in self.node.peers()}
        for f in files:
            f.holders &= connected
        return [f for f in files if f.holders]

    # --------------------------------------------------------------- handlers

    def _on_file(self, conn: Connection, msg: dict, payload: bytes) -> None:
        """FILE_ANNOUNCE and HAVE say the same thing: this peer has this file."""
        file_id, name, size = msg.get("file_id"), msg.get("name"), msg.get("size")
        if (not isinstance(file_id, str) or not _FILE_ID_RE.fullmatch(file_id)
                or not isinstance(name, str) or not 1 <= len(name) <= _MAX_NAME
                or type(size) is not int or not 0 <= size <= _MAX_SIZE):
            log.warning("ignored a bad %s from %s", msg["type"], conn.peer_id)
            return
        connected = {p.node_id for p in self.node.peers()} | {conn.peer_id}
        with self.lock:
            search = self._searches.get(file_id)
            if search is not None and msg["type"] == HAVE:
                search.answered.add(conn.peer_id)
                if search.answered >= search.asked:
                    search.complete.set()
            remote = self._remote.setdefault(file_id, RemoteFile(file_id, name, size, set()))
            if self._announced_on.get((file_id, conn.peer_id)) is conn:
                return
            self._announced_on[file_id, conn.peer_id] = conn
            remote.holders.add(conn.peer_id)
            # Under the lock, so events arrive in the order in which the holders were added.
            self.node.events.put(Event(FILE_AVAILABLE, {
                "file_id": file_id, "name": remote.name, "size": remote.size,
                "holders": sorted(remote.holders & connected)}))

    def _on_who_has(self, conn: Connection, msg: dict, payload: bytes) -> None:
        file_id = msg.get("file_id")
        if not isinstance(file_id, str):
            log.warning("ignored a bad WHO_HAS from %s", conn.peer_id)
            return
        shared = self.find_shared(file_id)
        # Otherwise the peer would count on us, and find out only when it asks for the first chunk.
        # The file stays in the table: a USB stick, for example, may be plugged in again.
        if shared is not None and shared.is_unchanged():
            self.node.reply(conn, self._describe(HAVE, shared.manifest))
