"""Throughput experiments; writes results/raw/throughput.csv (plan §12).

    py -m bench.run_matrix                        all experiments, 5 times each (about an hour)
    py -m bench.run_matrix --quick                tiny files, once, to check that everything works
    py -m bench.run_matrix --experiments E2 E3    only these

All experiments run once, then all of them a second time, and so on. If the computer gets
slower for a while, this hits every configuration a little, and not one of them completely.
"""

import argparse
import contextlib
import ctypes
import itertools
import json
import os
import sys
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Callable, Iterator

from bench.launch import WORK, BenchError, Cluster, cluster, next_event
from bench.make_files import FOLDER, MB, SIZES, make_file
from bench.rtt_test import BUSY, IDLE, RTT_COLUMNS, CsvFile, measure
from peersync.app import set_full_speed
from peersync.config import Settings
from peersync.events import TRANSFER_DONE, TRANSFER_FAILED, TRANSFER_PROGRESS, TRANSFER_WAITING

ROOT = Path(__file__).resolve().parent.parent
THROUGHPUT_COLUMNS = ("run_id", "timestamp", "setup", "mode", "file_size_bytes", "chunk_size", "num_sources",
                      "upload_limit_bps", "repeat", "duration_s", "verify_s", "throughput_MBps", "chunks_per_peer",
                      "peer_failures", "verified")
SINGLE_PC, MULTI_PC = "single-pc", "multi-pc"
UNLIMITED, LIMITED, HETERO, FAULT = "unlimited", "limited", "hetero", "fault"
KIB = 1024
SHORT_ID = 8                                # characters of a node ID in the results
LIMIT_TOLERANCE = 1.1                       # gate G12.5
EVENT_S = 120                               # longest silence during a download, before we give up


class DownloadFailed(BenchError):
    """PeerSync gave up a download, for example because its only source was lost."""


@dataclass(frozen=True)
class Group:
    """Runs that share the same nodes: one download for each size."""
    experiment: str
    mode: str
    limits: tuple[float | None, ...]        # one source for each entry, in bytes per second
    sizes: tuple[int, ...]
    settings: Settings = Settings()


def experiments(quick: bool) -> dict[str, list[Group]]:
    """The experiments of plan §12. E5 is measured by rtt_test.py."""
    if quick:
        sizes, big, limit, unequal, chunk = (2 * MB, 4 * MB), 4 * MB, 1 * MB, (0.4 * MB, 1 * MB, 2 * MB), 64 * KIB
        counts, chunk_sizes = (1, 2), (16 * KIB, 64 * KIB, 256 * KIB)
    else:
        sizes, big, limit, unequal, chunk = SIZES, 250 * MB, 5 * MB, (2 * MB, 5 * MB, 10 * MB), 1024 * KIB
        counts, chunk_sizes = (1, 2, 3, 4), (256 * KIB, 1024 * KIB, 4096 * KIB)
    # With a limit, a source may first send UPLOAD_BURST_S seconds of data at once. That is a fifth
    # of 10 MB from 4 sources, and would look like a higher speed. So: a much smaller head start.
    normal = Settings(CHUNK_SIZE=chunk, UPLOAD_BURST_S=0.02)
    free = (None,) * 3
    return {
        "E1": [Group("E1", UNLIMITED, (None,) * n, sizes, normal) for n in counts],
        "E2": [Group("E2", LIMITED, (limit,) * n, sizes, normal) for n in counts],
        "E3": [Group("E3", HETERO, unequal, (big,), normal)],
        "E4": [Group("E4", FAULT, (limit,) * 3, (big,), normal)],
        "E5": [Group("E5", UNLIMITED, free, (sizes[-1],), normal)],
        "E6": [Group("E6", UNLIMITED, free, (big,), Settings(CHUNK_SIZE=c)) for c in chunk_sizes],
        # The CSV has no column for the requests in flight, so the experiment's name tells it.
        "E7": [Group(f"E7-{n}", UNLIMITED, free, (big,), Settings(CHUNK_SIZE=chunk, REQUESTS_IN_FLIGHT=n))
               for n in (1, 2)],
    }


def download(c: Cluster, name: str, kill_at_half: bool = False) -> dict:
    """Download one file and delete it again. Returns the data of the `transfer_done` event."""
    transfer_id = c.node.download(c.file_ids[name])
    while True:
        event = next_event(c.node, EVENT_S, f"the download of {name}")
        d = event.data
        if d.get("transfer_id") != transfer_id:
            continue
        if event.kind == TRANSFER_PROGRESS and kill_at_half and 2 * d["done_chunks"] >= d["total_chunks"]:
            c.sources[0].kill()
            kill_at_half = False
        elif event.kind == TRANSFER_FAILED:
            raise DownloadFailed(f"the download of {name} failed: {d['reason']}")
        elif event.kind == TRANSFER_WAITING:            # the pause would count as download time
            raise DownloadFailed(f"the download of {name} failed: all its sources are lost")
        elif event.kind == TRANSFER_DONE:
            Path(d["path"]).unlink()
            return d


def run_group(group: Group, files: dict[int, Path], work: Path = WORK, setup: str = SINGLE_PC,
              make_cluster: Callable | None = None) -> Iterator[dict]:
    """Do all downloads of a group. Gives one CSV row for each, without run_id and repeat."""
    with (make_cluster or cluster)([files[size] for size in group.sizes], group.limits, group.settings, work) as c:
        ids = [s.node_id[:SHORT_ID] for s in c.sources]
        for size in group.sizes:
            d = download(c, files[size].name, kill_at_half=group.mode == FAULT)
            if group.mode == FAULT and not d["failures"]:
                raise BenchError("the killed source made no difference, so this run doesn't show anything")
            chunks = {i[:SHORT_ID]: n for i, n in d["per_peer"].items()}
            limit = {UNLIMITED: 0, HETERO: json.dumps(dict(zip(ids, group.limits)))}.get(group.mode, group.limits[0])
            row = dict(setup=setup, mode=group.mode, file_size_bytes=size,
                       chunk_size=group.settings.CHUNK_SIZE, num_sources=len(ids), upload_limit_bps=limit,
                       duration_s=round(d["duration_s"], 4), verify_s=round(d["verify_s"], 4),
                       throughput_MBps=round(size / MB / d["duration_s"], 3),
                       chunks_per_peer=json.dumps({i: chunks.get(i, 0) for i in ids}),
                       peer_failures=sum(d["failures"].values()), verified=d["verified"])
            check_limit(row, group.limits)
            yield row


def check_limit(row: dict, limits: tuple[float | None, ...]) -> None:
    """Faster than the sources may send together? Then the limiter is broken, and the run is invalid."""
    if None in limits:
        return
    most = sum(limits) / MB * LIMIT_TOLERANCE
    if row["throughput_MBps"] > most:
        raise BenchError(f"invalid run: {row['throughput_MBps']} MB/s, but the upload limits allow {most:.2f}")


def check_power(battery: bool | None) -> None:
    """Results with and without mains power can't be compared, so one table must not mix them."""
    if battery is not None and on_battery() != battery:
        raise BenchError("the power cable was plugged in or out. Delete these results and measure again")


def now() -> str:
    return datetime.now().isoformat(timespec="seconds")


def run_ids() -> Callable[[str], str]:
    """Gives the experiments of this start their numbers: E2-20261226-211002-021"""
    batch, numbers = datetime.now().strftime("%Y%m%d-%H%M%S"), itertools.count(1)
    return lambda experiment: f"{experiment}-{batch}-{next(numbers):03}"


def save(csv_file: CsvFile, run_id: str, repeat: int, repeats: int, row: dict) -> None:
    """Write a row of run_group() to the file and to the screen."""
    row = {"run_id": run_id, "timestamp": now(), "repeat": repeat, **row}
    csv_file.add({column: row[column] for column in THROUGHPUT_COLUMNS})
    print(f"{repeat}/{repeats}  {run_id.rsplit('-', 3)[0]:<5} {row['file_size_bytes'] / MB:>5g} MB  "
          f"{row['num_sources']} sources  {row['duration_s']:>7.2f} s  {row['throughput_MBps']:>7.1f} MB/s  "
          f"{row['chunks_per_peer']}", flush=True)


def run(names: list[str], repeats: int, quick: bool, out: Path, append: bool = False,
        files_folder: Path = FOLDER, work: Path = WORK) -> None:
    chosen = {name: groups for name, groups in experiments(quick).items() if name in names}
    rtt = chosen.pop("E5", [])
    throughput_csv = CsvFile(out / "throughput.csv", THROUGHPUT_COLUMNS, append) if chosen else None
    rtt_csv = CsvFile(out / "rtt.csv", RTT_COLUMNS, append) if rtt else None
    groups = [group for groups in chosen.values() for group in groups]
    files = {size: make_file(files_folder, size) for group in groups + rtt for size in group.sizes}
    run_id = run_ids()
    battery = None if quick else on_battery()           # nobody compares quick results
    for repeat in range(1, repeats + 1):
        for group in groups:
            check_power(battery)
            for row in run_group(group, files, work):
                save(throughput_csv, run_id(group.experiment), repeat, repeats, row)
        for group in rtt:
            check_power(battery)
            delays = measure(files[group.sizes[0]], len(group.limits), 10 if quick else 100, group.settings, work)
            for condition in (IDLE, BUSY):
                this_run, at = run_id(group.experiment), now()
                for seq, rtt_ms in enumerate(delays[condition], 1):
                    rtt_csv.add(dict(run_id=this_run, timestamp=at, setup=SINGLE_PC, condition=condition,
                                     num_peers=len(group.limits), seq=seq, rtt_ms=round(rtt_ms, 3)))
                print(f"{repeat}/{repeats}  {group.experiment:<5} {condition:<15} "
                      f"mean {sum(delays[condition]) / len(delays[condition]):.2f} ms", flush=True)


def repeats(text: str) -> int:
    if not text.isdecimal() or int(text) == 0:
        raise argparse.ArgumentTypeError(f"{text!r} is not a number from 1 up")
    return int(text)


def on_battery() -> bool:
    """On battery the processor is slower, so results without a limit are lower."""
    if os.name != "nt":
        return False
    status = (ctypes.c_ubyte * 12)()        # SYSTEM_POWER_STATUS; its first byte: 0 = no mains power
    return bool(ctypes.WinDLL("kernel32").GetSystemPowerStatus(status)) and status[0] == 0


def warn_on_battery() -> None:
    if on_battery():
        print("warning: this computer runs on battery, so results without a limit will be lower. Better plug it in", file=sys.stderr)


@contextlib.contextmanager
def no_power_saving() -> Iterator[None]:
    """Keep the computer awake and this program at full speed. Ends with the program at the latest.

    All experiments take longer than many computers wait before they go to sleep. And on battery,
    Windows 11 slows programs without a window down: 160 instead of 340 MB/s from one source.
    """
    if os.name != "nt":
        yield
        return
    set_state = ctypes.WinDLL("kernel32").SetThreadExecutionState
    until_changed, no_sleep = 0x80000000, 0x00000001        # from the Windows API
    set_state(ctypes.c_uint(until_changed | no_sleep))
    set_full_speed(True)
    try:
        yield
    finally:
        set_full_speed(False)
        set_state(ctypes.c_uint(until_changed))


def main(argv: list[str] | None = None) -> int:
    names = list(experiments(quick=True))
    p = argparse.ArgumentParser(prog="bench.run_matrix", description="Measure PeerSync (plan §12).")
    p.add_argument("--quick", action="store_true", help="tiny files, once, under a minute")
    p.add_argument("--experiments", nargs="+", choices=names, default=names, metavar="E", help="for example E1 E2")
    p.add_argument("--repeats", type=repeats, default=None, help="default 5, with --quick 1")
    p.add_argument("--out", type=Path, default=None, help="default results/raw, with --quick nodes/bench/quick-<time>")
    p.add_argument("--append", action="store_true", help="add to existing result files")
    args = p.parse_args(argv)
    # Quick results are no measurements, so they never go to results/ by themselves.
    out = args.out or (WORK / f"quick-{time.strftime('%Y%m%d-%H%M%S')}" if args.quick else ROOT / "results" / "raw")
    warn_on_battery()
    try:
        with no_power_saving():
            run(args.experiments, args.repeats or (1 if args.quick else 5), args.quick, out, args.append)
    except BenchError as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("stopped. Every finished run is in the results", file=sys.stderr)
        return 1
    print(f"results: {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
