"""Manifest: how a file is cut into chunks, and the SHA-256 hashes that prove them (plan §4, §7).

The file ID is itself a hash of the manifest (ADR 0008). So a downloader that knows only the
ID can check the chunk list, then each chunk against the list, then the whole file.
"""

import hashlib
import json
import os
import re
import threading
from dataclasses import dataclass
from pathlib import Path

from peersync.protocol import MAX_HEADER_BYTES, MAX_PAYLOAD_BYTES

_SHA256_RE = re.compile(r"[0-9a-f]{64}")
# The chunk list travels in one message header: 64 hex digits, two quotes and a comma for each
# chunk. The rest of the header needs far less than the bytes kept free here.
_BYTES_PER_CHUNK_HASH = 67
_HEADER_SPARE_BYTES = 4096
MAX_CHUNKS = (MAX_HEADER_BYTES - _HEADER_SPARE_BYTES) // _BYTES_PER_CHUNK_HASH


@dataclass(frozen=True)
class Manifest:
    file_id: str
    name: str
    size: int
    chunk_size: int
    file_sha256: str
    chunk_hashes: list[str]

    @property
    def num_chunks(self) -> int:
        return len(self.chunk_hashes)


def build_manifest(path: str | os.PathLike, chunk_size: int, stop: threading.Event | None = None) -> Manifest:
    """Hash a file, reading it once and one chunk at a time.

    hashlib releases Python's global lock while it works on a block, so other threads
    (chat, for example) keep running. If `stop` gets set, raises InterruptedError.
    """
    whole, chunk_hashes, size = hashlib.sha256(), [], 0
    buffer = bytearray(chunk_size)          # reused, so memory use doesn't depend on the file size
    view = memoryview(buffer)
    with open(path, "rb") as f:
        while n := f.readinto(buffer):      # a full chunk every time, except at the end
            if stop is not None and stop.is_set():
                raise InterruptedError(f"stopped while hashing {path}")
            chunk_hashes.append(hashlib.sha256(view[:n]).hexdigest())
            whole.update(view[:n])
            size += n
    file_sha256 = whole.hexdigest()
    file_id = _make_id(size, chunk_size, file_sha256, chunk_hashes)
    # The disk allows names that aren't valid Unicode, but they can't be sent. The name is only a label.
    name = Path(path).name.encode("utf-8", "replace").decode("utf-8")
    return Manifest(file_id, name, size, chunk_size, file_sha256, chunk_hashes)


def file_sha256(path: str | os.PathLike, block_size: int, stop: threading.Event | None = None) -> str:
    """SHA-256 of a whole file, read block by block. If `stop` gets set, raises InterruptedError."""
    whole, buffer = hashlib.sha256(), bytearray(block_size)
    view = memoryview(buffer)
    with open(path, "rb") as f:
        while n := f.readinto(buffer):
            if stop is not None and stop.is_set():
                raise InterruptedError(f"stopped while checking {path}")
            whole.update(view[:n])
    return whole.hexdigest()


def parse_manifest(msg: dict, file_id: str) -> Manifest:
    """Turn a MANIFEST message into a Manifest. Raises ValueError unless it proves to be `file_id`'s."""
    fields = [msg.get(k) for k in ("file_id", "name", "size", "chunk_size", "file_sha256", "chunk_hashes")]
    manifest = Manifest(*fields)
    if manifest.file_id != file_id:
        raise ValueError("wrong chunk list: it is for another file")
    if not isinstance(manifest.name, str):
        raise ValueError("wrong chunk list: bad name")
    if type(manifest.size) is not int or manifest.size < 0:
        raise ValueError("wrong chunk list: bad size")
    if type(manifest.chunk_size) is not int or not 1 <= manifest.chunk_size <= MAX_PAYLOAD_BYTES:
        raise ValueError("wrong chunk list: bad chunk size")
    if not isinstance(manifest.chunk_hashes, list) or not all(
            isinstance(h, str) and _SHA256_RE.fullmatch(h) for h in [manifest.file_sha256, *manifest.chunk_hashes]):
        raise ValueError("wrong chunk list: bad hash")
    if manifest.num_chunks != count_chunks(manifest.size, manifest.chunk_size):
        raise ValueError("wrong chunk list: wrong number of chunks")
    if manifest_id(manifest) != file_id:
        raise ValueError("wrong chunk list: it doesn't match the file ID")
    return manifest


def count_chunks(size: int, chunk_size: int) -> int:
    return (size + chunk_size - 1) // chunk_size


def manifest_id(manifest: Manifest) -> str:
    """Recompute the file ID. If it differs from manifest.file_id, the manifest is false."""
    return _make_id(manifest.size, manifest.chunk_size, manifest.file_sha256, manifest.chunk_hashes)


def _make_id(size: int, chunk_size: int, file_sha256: str, chunk_hashes: list[str]) -> str:
    # One fixed text form, so every node computes the same ID. The name is left out: the same
    # content under another name is the same file, and can be downloaded from both holders.
    text = json.dumps({"size": size, "chunk_size": chunk_size, "file_sha256": file_sha256,
                       "chunk_hashes": chunk_hashes}, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def chunk_range(manifest: Manifest, index: int) -> tuple[int, int]:
    """Where chunk `index` lies in the file: (offset, length). The last one may be shorter."""
    if not 0 <= index < manifest.num_chunks:
        raise IndexError(f"chunk {index} doesn't exist; the file has {manifest.num_chunks}")
    offset = index * manifest.chunk_size
    return offset, min(manifest.chunk_size, manifest.size - offset)


def verify_chunk(manifest: Manifest, index: int, data: bytes) -> bool:
    """Is this exactly chunk `index`? Checks the length first, because that is cheap."""
    return (len(data) == chunk_range(manifest, index)[1]
            and hashlib.sha256(data).hexdigest() == manifest.chunk_hashes[index])
