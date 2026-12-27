"""Message-delay experiments; writes results/raw/rtt.csv (plan §12).

Does the chat stay fast while a big file is coming in? The same number of messages is sent
twice: with nothing else going on, and during a download from the very peers that must
answer. The delay is the time until the ACK is back, measured by one clock.

    py -m bench.run_matrix --experiments E5
"""

import csv
import time
from pathlib import Path

from bench.launch import WORK, BenchError, Cluster, cluster, next_event
from peersync.config import Settings
from peersync.events import MESSAGE_ACKED, TRANSFER_FAILED, TRANSFER_PROGRESS, TRANSFER_WAITING

RTT_COLUMNS = ("run_id", "timestamp", "setup", "condition", "num_peers", "seq", "rtt_ms")
IDLE, BUSY = "idle", "during_transfer"
ACK_S = 30                                  # longest wait for an event
PAUSE_S = 0.01                              # between messages, so they spread over the download


class CsvFile:
    """Adds rows to a results file. Every row is on the disk before the next run starts."""

    def __init__(self, path: Path, columns: tuple[str, ...], append: bool = False):
        self.path, self.columns = path, columns
        path.parent.mkdir(parents=True, exist_ok=True)
        if append and path.exists():
            with open(path, newline="", encoding="utf-8") as f:
                if tuple(next(csv.reader(f), ())) != columns:
                    raise BenchError(f"{path} has other columns, so nothing can be added to it")
            return
        try:
            with open(path, "x", newline="", encoding="utf-8") as f:
                csv.writer(f, lineterminator="\n").writerow(columns)
        except FileExistsError:             # hours of measuring must not be lost by mistake
            raise BenchError(f"{path} already exists. Move it away, or add to it with --append") from None

    def add(self, row: dict) -> None:
        if tuple(row) != self.columns:
            raise BenchError(f"wrong columns: {tuple(row)}")
        with open(self.path, "a", newline="", encoding="utf-8") as f:
            csv.writer(f, lineterminator="\n").writerow(row.values())


def measure(file: Path, num_peers: int, count: int, settings: Settings, work: Path = WORK) -> dict[str, list[float]]:
    """`count` round trips in ms with an idle network, and as many during downloads of `file`."""
    delays: dict[str, list[float]] = {IDLE: [], BUSY: []}
    while len(delays[BUSY]) < count:        # a fast computer may need more than one download
        with cluster([file], [None] * num_peers, settings, work) as c:
            if not delays[IDLE]:
                delays[IDLE] = _round_trips(c, count, None)
            new = _round_trips(c, count - len(delays[BUSY]), c.node.download(c.file_ids[file.name]))
        if not new:
            raise BenchError("the file is too small: no message came back during its download")
        delays[BUSY] += new
    return delays


def _round_trips(c: Cluster, count: int, transfer_id: str | None) -> list[float]:
    """Send one message after the other. With a transfer_id, only while its chunks are coming in."""
    delays: list[float] = []
    if transfer_id is not None and _next_event(c, transfer_id, None) is None:       # wait for the first chunks
        return delays
    while len(delays) < count:
        source = c.sources[len(delays) % len(c.sources)]
        msg_id = c.node.send_private(source.node_id, "ping")
        rtt_ms = _next_event(c, transfer_id, msg_id)
        if rtt_ms is None:                  # the download ended first, so this one doesn't count
            break
        delays.append(rtt_ms)
        time.sleep(PAUSE_S)
    return delays


def _next_event(c: Cluster, transfer_id: str | None, msg_id: str | None) -> float | None:
    """Wait for the ACK of msg_id and return its delay; None if the last chunk came in before it.

    Without a msg_id, wait for the first progress of the download and return 0.
    """
    while True:
        event = next_event(c.node, ACK_S, "an ACK or the download")
        d = event.data
        if msg_id is not None and event.kind == MESSAGE_ACKED and d["msg_id"] == msg_id:
            return d["rtt_ms"]
        if transfer_id is None or d.get("transfer_id") != transfer_id:
            continue
        if event.kind == TRANSFER_FAILED:
            raise BenchError(f"the download failed: {d['reason']}")
        if event.kind == TRANSFER_WAITING:              # without a download there is nothing to compare
            raise BenchError("the download failed: all its sources are lost")
        if event.kind == TRANSFER_PROGRESS:
            if d["done_chunks"] == d["total_chunks"]:
                return None
            if msg_id is None:
                return 0.0
