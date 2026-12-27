"""DownloadManager: downloads files in chunks from peers (plan §3, P6-P8).

How the parallel part works: a coordinator thread puts every chunk number in one shared
queue and starts one worker thread per source, each with its own connection. A worker takes
a number, fetches that chunk, checks it, writes it, and takes the next. So a fast source
simply comes back for more work sooner, and nobody has to plan who sends what. This is
dynamic load balancing; a fixed split would make everyone wait for the slowest source.

A worker asks for the next chunk before the current one has arrived (REQUESTS_IN_FLIGHT). The
source reads and sends it while we are still checking and writing, so neither side sits idle.

When a source fails, only its unfinished chunks are lost. They go back in the queue and
another worker fetches them. If all sources are lost, for example because the Wi-Fi was off for a
moment, the coordinator keeps the chunks it has, waits until a source is back and starts new
workers for the rest. The download fails if a chunk can't be had or nobody comes back in time.

Nothing from the network is trusted. The chunk list is checked against the file ID, every
chunk against the list, and at the end the whole file. Until then the data is in a `.part`
file, so a file under its real name is always complete and correct.
"""

import ctypes
import dataclasses
import logging
import os
import re
import socket
import threading
import time
import uuid
from collections import Counter, deque
from pathlib import Path
from typing import BinaryIO

from peersync.config import Settings
from peersync.events import (TRANSFER_DONE, TRANSFER_FAILED, TRANSFER_PEER_FAILED, TRANSFER_PROGRESS,
                             TRANSFER_STARTED, TRANSFER_WAITING, Event)
from peersync.file_store import FileStore
from peersync.manifest import Manifest, chunk_range, file_sha256, parse_manifest, verify_chunk
from peersync.node import Node
from peersync.protocol import (CHUNK_DATA, CHUNK_ERROR, CHUNK_REQUEST, ERROR, MANIFEST, MANIFEST_REQUEST,
                               ConnectionClosed, DeadlineReader, ProtocolError, make_msg, recv_frame, send_frame)

if os.name == "nt":
    import msvcrt

log = logging.getLogger(__name__)

# Names that Windows treats as devices, with or without an extension.
_RESERVED = {"CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$",
             *(f"{device}{n}" for device in ("COM", "LPT") for n in "0123456789¹²³")}
_ILLEGAL_RE = re.compile(r'[<>:"/\\|?*\x00-\x1f\x7f]')
_MAX_NAME_BYTES = 230                       # leaves room for " (123)" and ".part" below 255


@dataclasses.dataclass
class TransferStatus:
    transfer_id: str
    file_id: str
    name: str
    size: int
    state: str = "running"                  # "running", "done" or "failed"
    done_chunks: int = 0
    total_chunks: int = 0
    per_peer: dict[str, int] = dataclasses.field(default_factory=dict)
    started_at: float = dataclasses.field(default_factory=time.time)
    finished_at: float | None = None


class SourceError(Exception):
    """A source refused a request or sent something wrong."""


class DiskError(Exception):
    """This computer could not write the file. No source is to blame."""


# The connection to a source is lost, silent or no longer usable.
_LOST = (ConnectionClosed, ProtocolError, OSError)
# Everything that can go wrong with a source.
_FAILURES = (SourceError, *_LOST)


class ChunkQueue:
    """The chunks still to fetch, shared by all workers of one download.

    Every chunk is in exactly one place: waiting here, with one worker, or done. Only the
    worker that holds a chunk may write it, so no chunk is ever written twice.

    A plain queue.Queue is not enough. An empty queue doesn't mean the work is finished: a
    chunk that is still with another worker may come back. And a chunk that failed should go
    to a different source, or one bad source could use up all its retries.
    """

    def __init__(self, num_chunks: int, sources: list[str], max_retries: int):
        self.error: Exception | None = None             # set once the download can't succeed
        self._max_retries = max_retries
        self._changed = threading.Condition()           # its lock protects everything here
        self._waiting = deque(range(num_chunks))
        self._left = num_chunks                         # not done yet: waiting or with a worker
        self._sources = set(sources)                    # still working
        self._failures: Counter[int] = Counter()        # chunk -> bad answers so far
        self._failed_by: dict[int, set[str]] = {}       # chunk -> sources that gave a bad answer

    def take(self, source_id: str, wait: bool = True) -> int | None:
        """The next chunk to get from this source, or None when there is nothing left to do.

        wait=False also returns None if there is nothing to take right now. A worker that
        still holds a chunk must use it: two workers could otherwise wait for each other.

        Otherwise it waits while the only chunks left are with other workers. This always ends: each of
        them delivers its chunk, gives it back or leaves, and all of that has a time limit.
        """
        with self._changed:
            while self._left and self.error is None:
                for position, index in enumerate(self._waiting):
                    failed_by = self._failed_by.get(index, set())
                    if source_id not in failed_by or failed_by >= self._sources:
                        del self._waiting[position]
                        return index
                if not wait:
                    return None
                self._changed.wait()
            return None

    def done(self) -> None:
        """The chunk is on the disk."""
        with self._changed:
            self._left -= 1
            if not self._left:
                self._changed.notify_all()

    def give_back(self, index: int) -> None:
        """The connection was lost. That isn't the chunk's fault, so it doesn't count as a retry."""
        with self._changed:
            self._waiting.append(index)
            self._changed.notify_all()

    def failed(self, index: int, source_id: str, reason: str) -> None:
        """The source gave a bad answer. The chunk is tried again, up to max_retries times."""
        with self._changed:
            self._failures[index] += 1
            self._failed_by.setdefault(index, set()).add(source_id)
            self._waiting.append(index)
            if self._failures[index] > self._max_retries and self.error is None:
                self.error = SourceError(f"chunk {index} failed {self._failures[index]} times, last: {reason}")
            self._changed.notify_all()

    def join(self, sources: list[str]) -> None:
        """These sources get workers. Call it before the workers start."""
        with self._changed:
            self._sources.update(sources)

    def leave(self, source_id: str) -> None:
        """This worker has ended. Chunks that only its source could still try are free again."""
        with self._changed:
            self._sources.discard(source_id)
            self._changed.notify_all()

    def abort(self, error: Exception) -> None:
        with self._changed:
            if self.error is None:
                self.error = error
            self._changed.notify_all()

    @property
    def finished(self) -> bool:
        with self._changed:
            return not self._left


class DownloadManager:

    def __init__(self, node: Node, files: FileStore):
        self.node = node
        self.files = files
        self._lock = threading.Lock()       # protects both tables
        self._downloads: dict[str, Download] = {}       # by transfer_id
        self._running: dict[str, Download] = {}         # by file_id

    def download(self, file_id: str) -> str:
        """Start a download and return its transfer_id at once. Events report how it goes.

        If this file is already being downloaded, returns the running download's transfer_id.
        """
        with self._lock:                    # check and add in one step
            download = self._running.get(file_id)
            if download is not None:
                return download.status.transfer_id
            download = Download(self.node, self.files, file_id)
            transfer_id = download.status.transfer_id
            self._running[file_id] = self._downloads[transfer_id] = download
        try:
            self.node.spawn(self._run, f"download-{transfer_id[:8]}", download)
        except RuntimeError:                # no thread left: forget it, or it would seem to run for ever
            with self._lock:
                del self._running[file_id], self._downloads[transfer_id]
            raise
        return transfer_id

    def _run(self, download: "Download") -> None:
        event = download.run()
        # Removed before anyone hears that it ended. Otherwise a new download() call right
        # after that event would get the transfer_id of the finished one.
        with self._lock:
            del self._running[download.status.file_id]
        self.node.events.put(event)

    def transfers(self) -> list[TransferStatus]:
        with self._lock:
            downloads = list(self._downloads.values())
        return [d.snapshot() for d in downloads]


class Download:

    def __init__(self, node: Node, files: FileStore, file_id: str):
        self.node = node
        self.files = files
        self.lock = threading.Lock()        # protects everything below
        self.status = TransferStatus(uuid.uuid4().hex, file_id, "", 0)
        self._bytes_done = 0
        self._last_progress = float("-inf")
        self._failures: Counter[str] = Counter()        # source -> bad answers and lost connections
        self._last_failure = ""
        self._bad: set[str] = set()         # sources that sent wrong data; never used again
        self._lost: set[str] = set()        # sources whose connection was lost; they may come back
        self._give_up_at: float | None = None           # set while we wait for a source: when to stop waiting

    def snapshot(self) -> TransferStatus:
        with self.lock:
            return dataclasses.replace(self.status, per_peer=dict(self.status.per_peer))

    def run(self) -> Event:
        """The coordinator. Always returns exactly one done or failed event."""
        try:
            event = self._event(TRANSFER_DONE, **self._download())
        except (*_FAILURES, DiskError) as e:
            event = self._event(TRANSFER_FAILED, reason=str(e))
        except Exception:
            log.exception("download failed")
            event = self._event(TRANSFER_FAILED, reason="internal error")
        with self.lock:
            self.status.state = "done" if event.kind == TRANSFER_DONE else "failed"
            self.status.finished_at = time.time()
        return event

    def _event(self, kind: str, **data) -> Event:
        return Event(kind, {"transfer_id": self.status.transfer_id, **data})

    def _emit(self, kind: str, **data) -> None:
        self.node.events.put(self._event(kind, **data))

    def _download(self) -> dict:
        file_id = self.status.file_id
        sources = self.files.find_sources(file_id)
        if not sources:
            raise SourceError("no sources")
        t0 = time.perf_counter()
        manifest, sources = self._get_manifest(sources)
        name = clean_name(manifest.name)
        with self.lock:
            self.status.name, self.status.size = name, manifest.size
            self.status.total_chunks = manifest.num_chunks
        self._emit(TRANSFER_STARTED, file_id=file_id, name=name, size=manifest.size, sources=sources)
        part = create_part(self.node.data_dir / "downloads", name, manifest.size)
        try:
            self._fetch_chunks(sources, manifest, part)
            duration = time.perf_counter() - t0
            # Every chunk is already checked. This catches what is left: a mistake while writing.
            if file_sha256(part, manifest.chunk_size, self.node.stopping) != manifest.file_sha256:
                raise SourceError("the finished file doesn't match its SHA-256")
            verify_s = time.perf_counter() - t0 - duration
            path = publish(part, name)
        except BaseException:
            part.unlink(missing_ok=True)
            raise
        self.files.add_verified(manifest, path)         # from now on, this node is a source too
        with self.lock:
            failures = dict(self._failures)
        return {"path": str(path), "duration_s": duration, "verify_s": verify_s,
                "throughput_MBps": manifest.size / 1e6 / duration, "verified": True,
                "per_peer": self.snapshot().per_peer, "failures": failures}

    def _get_manifest(self, sources: list[str]) -> tuple[Manifest, list[str]]:
        """Get the chunk list from the first source that sends the right one.

        Returns it with the sources that are left. A source that failed here is dropped.
        """
        reason: BaseException | None = None
        for i, source_id in enumerate(sources):
            try:
                with self.node.data_connection(source_id) as sock:
                    return Source(sock, self.node.settings).get_manifest(self.status.file_id), sources[i:]
            except _FAILURES as e:
                reason = e
                self._count_failure(source_id, str(e))
                self._dropped(source_id, str(e))
        raise SourceError(f"nobody who has this file could send it: {reason}")

    def _fetch_chunks(self, sources: list[str], manifest: Manifest, part: Path) -> None:
        """Fetch all chunks. If every source is lost, wait for one and go on with the chunks that are missing."""
        chunks = ChunkQueue(manifest.num_chunks, sources, self.node.settings.MAX_CHUNK_RETRIES)
        while True:
            self._run_workers(sources, manifest, part, chunks)
            finished = chunks.finished
            if self.node.stopping.is_set() and not finished:
                raise SourceError("the node is stopping")
            if chunks.error is not None:
                raise chunks.error
            with self.lock:
                if finished:
                    self._emit_progress()   # the last one always shows the full count
                    return
                if not self._lost:          # nobody who could come back
                    raise SourceError(f"nobody who has this file could send it: {self._last_failure}")
            sources = self._wait_for_sources()
            chunks.join(sources)

    def _wait_for_sources(self) -> list[str]:
        """All sources are lost. Ask for the file again and again until somebody answers.

        The time limit counts from the last chunk that arrived. So a source that comes back but
        sends nothing can't keep the download alive for ever.
        """
        settings = self.node.settings
        with self.lock:
            is_new, reason = self._give_up_at is None, self._last_failure
            if is_new:
                self._give_up_at = time.monotonic() + settings.SOURCE_WAIT_S
            give_up_at = self._give_up_at
        if is_new:
            log.warning("all sources are lost, waiting for them: %s", reason)
            self._emit(TRANSFER_WAITING, timeout_s=settings.SOURCE_WAIT_S)
        found: list[str] = []
        while time.monotonic() < give_up_at:
            if self.node.stopping.wait(settings.SOURCE_RETRY_S):
                raise SourceError("the node is stopping")
            # Two answers in a row. Sources that were lost together come back shortly after each
            # other, and with the first answer only one of them would be used.
            before, found = found, [s for s in self.files.find_sources(self.status.file_id) if s not in self._bad]
            if before and found:
                log.info("going on with %d sources", len(found))
                return found
        raise SourceError(f"nobody who has this file came back within {settings.SOURCE_WAIT_S:g} seconds. "
                          f"The connection was lost: {reason}")

    def _run_workers(self, sources: list[str], manifest: Manifest, part: Path, chunks: ChunkQueue) -> None:
        """Start one worker per source and wait until all of them have ended."""
        workers = []
        for source_id in sources:
            name = f"worker-{self.status.transfer_id[:8]}-{source_id[:8]}"
            try:
                workers.append(self.node.spawn(self._work, name, source_id, manifest, part, chunks))
            except RuntimeError as e:       # no thread left: go on with the workers there are
                log.error("no worker for source %s: %s", source_id, e)
                with self.lock:
                    self._last_failure = str(e)
                chunks.leave(source_id)
        for worker in workers:
            worker.join()                   # always ends: each wait inside a worker has a limit

    def _work(self, source_id: str, manifest: Manifest, part: Path, chunks: ChunkQueue) -> None:
        """One worker thread: fetch chunks from one source until none are left."""
        try:
            # Its own connection and its own file handle, so the workers never wait for each
            # other. Chunks don't overlap, so writing them needs no lock either.
            with open(part, "r+b") as f:
                reason = self._fetch_from(source_id, manifest, f, chunks)
            if reason is not None:
                self._dropped(source_id, reason)
        except (DiskError, OSError) as e:
            chunks.abort(DiskError(f"can't write the file: {e}"))
        except Exception as e:
            log.exception("worker failed")
            chunks.abort(e)
        finally:
            chunks.leave(source_id)

    def _fetch_from(self, source_id: str, manifest: Manifest, f: BinaryIO, chunks: ChunkQueue) -> str | None:
        """Fetch from one source. Returns None at the end, or why this source had to be dropped."""
        asked: deque[int] = deque()         # requested but not answered yet; answers come in this order
        bad_in_a_row = 0
        try:
            with self.node.data_connection(source_id) as sock:
                source = Source(sock, self.node.settings)
                while True:
                    self._ask_ahead(source_id, source, manifest, chunks, asked)
                    if not asked:
                        return None
                    try:
                        data = source.receive_chunk(manifest, asked[0])
                    except SourceError as e:        # a bad answer, but the connection still works
                        self._count_failure(source_id, str(e))
                        chunks.failed(asked.popleft(), source_id, str(e))
                        bad_in_a_row += 1
                        if bad_in_a_row >= self.node.settings.MAX_PEER_FAILURES:
                            self._never_again(source_id)
                            return str(e)
                        continue
                    bad_in_a_row = 0
                    index = asked.popleft()
                    self._write(f, chunk_range(manifest, index)[0], data)
                    self._chunk_done(source_id, len(data))
                    chunks.done()
        except _LOST as e:
            if isinstance(e, ProtocolError):            # it answered, but with nonsense
                self._never_again(source_id)
            else:
                with self.lock:
                    self._lost.add(source_id)
            self._count_failure(source_id, str(e))
            return str(e)
        finally:
            # A late answer can't do harm: this connection is closed, so nobody reads it.
            for index in asked:
                chunks.give_back(index)

    def _ask_ahead(self, source_id: str, source: "Source", manifest: Manifest, chunks: ChunkQueue,
                   asked: deque[int]) -> None:
        """Request chunks until REQUESTS_IN_FLIGHT are on their way, or none are left to take."""
        while len(asked) < self.node.settings.REQUESTS_IN_FLIGHT:
            index = chunks.take(source_id, wait=not asked)
            if index is None:
                return
            asked.append(index)             # before sending: if that fails, it is given back
            source.request_chunk(manifest, index)

    @staticmethod
    def _write(f: BinaryIO, offset: int, data: bytearray) -> None:
        try:
            f.seek(offset)
            f.write(data)
        except OSError as e:                # not the source's fault, so not one of _LOST
            raise DiskError(str(e)) from e

    def _count_failure(self, source_id: str, reason: str) -> None:
        with self.lock:
            self._failures[source_id] += 1
            self._last_failure = reason

    def _never_again(self, source_id: str) -> None:
        with self.lock:
            self._bad.add(source_id)
            self._lost.discard(source_id)

    def _dropped(self, source_id: str, reason: str) -> None:
        """This source isn't used any more, unless all are lost and it comes back."""
        if self.node.stopping.is_set():
            return                          # we closed the connection ourselves
        log.warning("dropped source %s: %s", source_id, reason)
        with self.lock:
            if self._give_up_at is not None and source_id not in self._bad:
                return                      # still waiting: the user knows that nobody sends anything
        self._emit(TRANSFER_PEER_FAILED, node_id=source_id, reason=reason)

    def _chunk_done(self, source_id: str, size: int) -> None:
        with self.lock:                     # held for a moment only, never while fetching or writing
            self._give_up_at = None         # not waiting any more
            self.status.done_chunks += 1
            self.status.per_peer[source_id] = self.status.per_peer.get(source_id, 0) + 1
            self._bytes_done += size
            is_last = self.status.done_chunks == self.status.total_chunks
            due = time.monotonic() - self._last_progress >= 1 / self.node.settings.PROGRESS_EVENT_HZ
            if due and not is_last:         # the coordinator reports the last chunk
                self._emit_progress()

    def _emit_progress(self) -> None:
        """Call with the lock held: then the events are in order, and the count never goes back."""
        self._last_progress = time.monotonic()
        self._emit(TRANSFER_PROGRESS, done_chunks=self.status.done_chunks, total_chunks=self.status.total_chunks,
                   bytes_done=self._bytes_done, per_peer=dict(self.status.per_peer))


class Source:
    """Asks one peer for data over one connection, and checks every reply."""

    def __init__(self, sock: socket.socket, settings: Settings):
        self.sock = sock
        self.timeout = settings.CHUNK_TIMEOUT_S

    def _send(self, msg: dict) -> None:
        self.sock.settimeout(self.timeout)
        send_frame(self.sock, msg)

    def _receive(self, expected: str, what: str) -> tuple[dict, bytearray]:
        reply, payload = recv_frame(DeadlineReader(self.sock, self.timeout))
        if reply["type"] in (ERROR, CHUNK_ERROR):
            raise SourceError(f"{what}: the source refused: {str(reply.get('reason')):.200}")
        if reply["type"] != expected:
            raise SourceError(f"{what}: expected {expected}, got {reply['type']:.50}")
        return reply, payload

    def get_manifest(self, file_id: str) -> Manifest:
        self._send(make_msg(MANIFEST_REQUEST, file_id=file_id))
        reply, _ = self._receive(MANIFEST, "chunk list")
        try:
            return parse_manifest(reply, file_id)
        except ValueError as e:
            raise SourceError(str(e)) from e

    def request_chunk(self, manifest: Manifest, index: int) -> None:
        self._send(make_msg(CHUNK_REQUEST, file_id=manifest.file_id, index=index))

    def receive_chunk(self, manifest: Manifest, index: int) -> bytearray:
        """The answer to the oldest open request. Anything but the exact right bytes raises SourceError."""
        reply, data = self._receive(CHUNK_DATA, f"chunk {index}")
        if reply.get("file_id") != manifest.file_id:
            raise SourceError(f"chunk {index}: the reply is for another file")
        if type(reply.get("index")) is not int or reply["index"] != index:
            raise SourceError(f"chunk {index}: got chunk {reply.get('index')!r:.50} instead")
        if len(data) != chunk_range(manifest, index)[1]:
            raise SourceError(f"chunk {index}: wrong length {len(data)}")
        if not verify_chunk(manifest, index, data):
            raise SourceError(f"chunk {index}: wrong SHA-256")
        return data


# ------------------------------------------------------------------ file names

def clean_name(name: str) -> str:
    """Make a file name from the network safe: no folders, no special names, never empty."""
    name = name.encode("utf-8", "replace").decode("utf-8")          # drops invalid characters
    name = re.split(r"[/\\]", name)[-1]                             # keeps only the last part of a path
    name = _ILLEGAL_RE.sub("_", name).strip(" ").rstrip(". ")       # Windows drops trailing dots and spaces
    if not name:
        return "download"
    if name.split(".")[0].rstrip(" ").upper() in _RESERVED:
        name = "_" + name
    stem, suffix = os.path.splitext(name)
    if len(suffix.encode("utf-8")) > _MAX_NAME_BYTES // 2:          # not really an extension
        stem, suffix = name, ""
    room = _MAX_NAME_BYTES - len(suffix.encode("utf-8"))
    return stem.encode("utf-8")[:room].decode("utf-8", "ignore").rstrip(". ") + suffix


def numbered(name: str, n: int) -> str:
    """report.pdf, report (1).pdf, report (2).pdf, ..."""
    stem, suffix = os.path.splitext(name)
    return f"{stem} ({n}){suffix}" if n else name


def create_part(folder: Path, name: str, size: int) -> Path:
    """Create a full-size .part file that no other download uses."""
    folder.mkdir(parents=True, exist_ok=True)
    n = 0
    while True:
        part = folder / (numbered(name, n) + ".part")
        try:
            f = open(part, "xb")            # "x" fails if it exists: checking and creating in one step
        except FileExistsError:
            n += 1
            continue
        try:
            with f:
                set_size(f, size)           # reserves the space, so a full disk is noticed now
        except OSError:
            part.unlink(missing_ok=True)
            raise
        return part


def set_size(f: BinaryIO, size: int) -> None:
    """Give a new file its full size without writing the data twice.

    On Windows, Python's truncate() fills the file with zeros: 2.5 s for 500 MB when measured.
    The system call SetEndOfFile only reserves the space, in 2 ms.
    """
    if os.name != "nt":
        f.truncate(size)
        return
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.SetEndOfFile.argtypes = [ctypes.c_void_p]
    f.seek(size)
    if not kernel32.SetEndOfFile(msvcrt.get_osfhandle(f.fileno())):
        raise ctypes.WinError(ctypes.get_last_error())


def publish(part: Path, name: str) -> Path:
    """Give the finished file its real name, without ever replacing an existing file."""
    n = 0
    while True:
        path = part.with_name(numbered(name, n))
        try:
            if os.name == "nt":
                os.rename(part, path)       # Windows refuses to replace an existing file
            else:
                os.link(part, path)         # elsewhere rename() would replace it, but link() refuses
                os.unlink(part)
            return path
        except FileExistsError:
            n += 1
