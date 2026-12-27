"""Throughput with the sources on other laptops; adds to results/raw/throughput.csv (plan §12).

    py -m bench.laptops measure 3               on the computer that downloads, with 3 other laptops
    py -m bench.laptops source 192.168.1.5      on each of the others, with the address of that computer

Every laptop is started once. The measuring computer tells it when to start a node, with which
upload limit, and when to stop it. So 1, 2 and 3 sources can take turns, and if the Wi-Fi gets
slower for a while, this hits all of them. The commands use a connection of their own (one JSON
object per line), because the PeerSync nodes come and go. If it breaks, both sides stop.
"""

import argparse
import contextlib
import csv
import dataclasses
import json
import logging
import os
import shutil
import socket
import sys
import tempfile
import time
from pathlib import Path
from typing import Iterator, Sequence

from bench.launch import CTRL_C_S, START_S, STOP_S, WORK, BenchError, Cluster, link_file, wait_for_files
from bench.make_files import FOLDER, MB, SIZES, make_file
from bench.rtt_test import CsvFile
from bench.run_matrix import (MULTI_PC, ROOT, THROUGHPUT_COLUMNS, DownloadFailed, Group, check_power, experiments,
                              no_power_saving, on_battery, repeats, run_group, run_ids, save, warn_on_battery)
from peersync.app import build_node
from peersync.config import DEFAULT_PORT, Settings
from peersync.node import Node

HELLO = {"hello": "PeerSync bench source"}
CONNECT_S = 5
HELLO_S = 3                                 # for a new caller to say what it is
JOIN_S = 600                                # to start the program on all laptops
MAX_LINE = 64 * 1024
TRIES = 3                                   # for runs in which a source failed
MOST = 4                                    # laptops, as in the experiments on one PC


class Link:
    """The connection for commands between the measuring computer and one laptop."""

    def __init__(self, sock: socket.socket, address: str):
        self.address = address
        self._sock = sock
        self._data = b""

    def close(self) -> None:
        self._sock.close()

    def send(self, message: dict) -> None:
        try:
            self._sock.settimeout(CONNECT_S)
            self._sock.sendall(json.dumps(message).encode() + b"\n")
        except OSError as e:
            raise BenchError(f"lost the connection to {self.address}") from e

    def read(self, timeout: float | None = None) -> dict:
        """The next message. Waits in short steps, because Windows handles Ctrl+C only between them."""
        end = None if timeout is None else time.monotonic() + timeout
        while b"\n" not in self._data:
            left = CTRL_C_S if end is None else end - time.monotonic()
            if left <= 0:
                raise BenchError(f"{self.address} did not answer in time")
            try:
                self._sock.settimeout(min(CTRL_C_S, left))
                data = self._sock.recv(4096)
            except TimeoutError:
                continue
            except OSError as e:
                raise BenchError(f"lost the connection to {self.address}") from e
            if not data:
                raise BenchError(f"lost the connection to {self.address}")
            self._data += data
            if len(self._data) > MAX_LINE:
                raise BenchError(f"{self.address} sent something else than commands")
        line, _, self._data = self._data.partition(b"\n")
        try:
            message = json.loads(line)
        except (ValueError, RecursionError):
            message = None
        if not isinstance(message, dict):
            raise BenchError(f"{self.address} sent something else than commands")
        return message

    def answer(self, timeout: float) -> dict:
        """The reply to a command. Fails if the laptop reports an error."""
        reply = self.read(timeout)
        if "error" in reply:
            raise BenchError(f"{self.address} has a problem: {reply['error']}")
        return reply

    def is_closed(self) -> bool:
        try:
            self._sock.setblocking(False)
            return self._sock.recv(1, socket.MSG_PEEK) == b""       # looks at the data without taking it
        except BlockingIOError:             # nothing to read, but still connected
            return False
        except OSError:
            return True


# ----------------------------------------------------- the measuring computer

@dataclasses.dataclass
class Laptop:
    """One source in a running cluster."""
    node_id: str


class Laptops:
    """Waits for the laptops, and then uses them as sources."""

    def __init__(self, host: str, port: int):
        self.host = host
        self.links: list[Link] = []
        self._listener = socket.socket()
        try:
            if os.name == "nt":             # or a second program could share the port unnoticed
                self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
            self._listener.bind((host, port))
            self._listener.listen()
            self._listener.settimeout(CTRL_C_S)
        except OSError:
            self._listener.close()
            raise
        self.port = self._listener.getsockname()[1]

    def close(self) -> None:
        self._listener.close()
        for link in self.links:
            link.close()

    def wait_for(self, count: int, timeout: float) -> None:
        end = time.monotonic() + timeout
        while len(self.links) < count:
            if time.monotonic() > end:
                raise BenchError(f"only {len(self.links)} of {count} laptops came")
            with contextlib.suppress(OSError):              # nobody called, or the caller was gone at once
                sock, (address, _) = self._listener.accept()
                self._greet(Link(sock, address), count)
            # Somebody may have closed the program again and started it a second time.
            for link in [link for link in self.links if link.is_closed()]:
                print(f"{link.address} is gone again", flush=True)
                link.close()
                self.links.remove(link)
        self._listener.close()              # a further laptop gets an error at once, and doesn't wait for nothing

    def _greet(self, link: Link, count: int) -> None:
        with contextlib.suppress(BenchError):               # some other program
            if link.read(HELLO_S) == HELLO:
                self.links.append(link)
                print(f"laptop {len(self.links)} of {count}: {link.address}", flush=True)
                return
        link.close()

    @contextlib.contextmanager
    def cluster(self, files: Sequence[Path], limits: Sequence[float | None], settings: Settings = Settings(),
                work: Path = WORK) -> Iterator[Cluster]:
        """Like launch.cluster(), but the sources are the first len(limits) laptops."""
        used = self.links[:len(limits)]
        work.mkdir(parents=True, exist_ok=True)
        folder = Path(tempfile.mkdtemp(dir=work))
        node = build_node("receiver", 0, str(folder / "receiver"), host=self.host, settings=settings)
        try:
            try:
                node.start()
                for number, (link, limit) in enumerate(zip(used, limits), 1):       # all at the same time
                    link.send(dict(name=f"source{number}", port=node.port, limit=limit,
                                   sizes=[path.stat().st_size for path in files], settings=dataclasses.asdict(settings)))
                sources = [Laptop(link.answer(START_S)["node_id"]) for link in used]
                yield Cluster(node, sources, wait_for_files(node, {s.node_id for s in sources}, files))
            finally:
                node.stop()                 # first, or the sources would try to reach it again
                shutil.rmtree(folder, ignore_errors=True)
        except DownloadFailed:              # the laptops are still needed, for another try
            self._stop_nodes(used)
            raise
        self._stop_nodes(used)              # after any other error, the whole program ends

    @staticmethod
    def _stop_nodes(used: list[Link]) -> None:
        for link in used:
            link.send({"stop": True})
        for link in used:
            link.answer(STOP_S)

    def finish(self) -> None:
        """Tell the laptops that this is the end, and not a lost connection."""
        for link in self.links:
            link.send({"done": True})


def laptop_groups(quick: bool, count: int) -> list[Group]:
    """E1 and E2 with 1 to `count` sources. Fewer sizes than on one PC: a network needs more time."""
    sizes = (2 * MB, 4 * MB) if quick else (10 * MB, 100 * MB, 250 * MB)
    first = [experiments(quick)[name][0] for name in ("E2", "E1")]          # with one source
    return [dataclasses.replace(group, limits=group.limits * n, sizes=sizes) for n in range(1, count + 1) for group in first]


def run_until_complete(group: Group, files: dict[int, Path], work: Path, laptops: Laptops) -> list[dict]:
    """The rows of one group. If a source failed, they say nothing about n sources: measure again."""
    for _ in range(TRIES):
        try:
            rows = list(run_group(group, files, work, MULTI_PC, laptops.cluster))
            if not any(row["peer_failures"] for row in rows):
                return rows
            problem = "a laptop failed during a download"
        except DownloadFailed as e:
            problem = str(e)
        print(f"not counted: {problem}. Measuring this again", flush=True)
    raise BenchError(f"{TRIES} times in a row, a laptop failed. Is the network good enough?")


def measure(laptops: Laptops, count: int, times: int, quick: bool, out: Path,
            files_folder: Path = FOLDER, work: Path = WORK) -> None:
    csv_file = CsvFile(out / "throughput.csv", THROUGHPUT_COLUMNS)
    groups, run_id = laptop_groups(quick, count), run_ids()
    files = {size: make_file(files_folder, size) for group in groups for size in group.sizes}
    battery = None if quick else on_battery()
    for repeat in range(1, times + 1):
        for group in groups:
            check_power(battery)
            for row in run_until_complete(group, files, work, laptops):
                save(csv_file, run_id(group.experiment), repeat, times, row)


def add_results(new: Path, results: Path) -> None:
    """Copy the finished rows to the results of the other experiments."""
    with open(new / "throughput.csv", newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    csv_file = CsvFile(results / "throughput.csv", THROUGHPUT_COLUMNS, append=True)
    for row in rows:
        csv_file.add(row)


def has_results(results: Path) -> bool:
    """Did several laptops already measure something?"""
    with contextlib.suppress(FileNotFoundError), open(results / "throughput.csv", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        if tuple(reader.fieldnames or ()) != THROUGHPUT_COLUMNS:        # better now than after half an hour
            raise BenchError(f"{f.name} has other columns, so nothing can be added to it")
        return any(row["setup"] == MULTI_PC for row in reader)
    return False


# --------------------------------------------------------------- a source laptop

def run_source(host: str, port: int, listen_on: str = "0.0.0.0", files_folder: Path = FOLDER, work: Path = WORK) -> None:
    """Do what the measuring computer says, until it is finished."""
    try:
        sock = socket.create_connection((host, port), CONNECT_S)
    except OSError as e:
        raise BenchError(f"can't reach {host}. Start `measure` there first, then try again ({e})") from e
    with contextlib.closing(Link(sock, host)) as link:
        link.send(HELLO)
        print("connected. This laptop now works by itself, until all measurements are finished", flush=True)
        while not (command := link.read()).get("done"):
            try:
                with _source_node(command, host, listen_on, files_folder, work) as node:
                    link.send({"node_id": node.node_id})
                    link.read()             # the command to stop
            except (OSError, ValueError, KeyError, TypeError) as e:
                link.send({"error": f"{type(e).__name__}: {e}"})
                raise BenchError(f"could not start the node: {e}") from e
            link.send({"stopped": True})


@contextlib.contextmanager
def _source_node(command: dict, host: str, listen_on: str, files_folder: Path, work: Path) -> Iterator[Node]:
    if not all(type(size) is int and 0 < size <= max(SIZES) for size in command["sizes"]):
        raise ValueError("wrong file sizes")            # a mistake must not fill the disk
    work.mkdir(parents=True, exist_ok=True)
    folder = Path(tempfile.mkdtemp(dir=work))
    try:
        (folder / "shared").mkdir()
        for size in command["sizes"]:
            path = make_file(files_folder, size)
            link_file(path, folder / "shared" / path.name)
        node = build_node(command["name"], 0, str(folder), host=listen_on, upload_limit_bps=command["limit"],
                          settings=Settings(**command["settings"]))
        try:
            node.start()
            node.connect(host, command["port"])
            yield node
        finally:
            node.stop()
    finally:
        shutil.rmtree(folder, ignore_errors=True)


# --------------------------------------------------------------------- program

def laptop_count(text: str) -> int:
    if not text.isdecimal() or not 1 <= int(text) <= MOST:
        raise argparse.ArgumentTypeError(f"{text!r} is not a number from 1 to {MOST}")
    return int(text)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="bench.laptops", description="Measure PeerSync with several laptops (plan §12).")
    commands = p.add_subparsers(dest="command", required=True)
    m = commands.add_parser("measure", help="on the computer that downloads")
    m.add_argument("count", type=laptop_count, help="number of other laptops")
    m.add_argument("--quick", action="store_true", help="tiny files, once; the results stay in nodes/bench")
    m.add_argument("--repeats", type=repeats, default=None, help="default 5, with --quick 1")
    m.add_argument("--results", type=Path, default=ROOT / "results" / "raw", help="folder with throughput.csv")
    m.add_argument("--append", action="store_true", help="add to earlier results of several laptops")
    s = commands.add_parser("source", help="on every other laptop")
    s.add_argument("address", help="the computer on which `measure` runs, for example 192.168.1.5")
    for parser in (m, s):
        parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="for the commands (default %(default)s)")
        parser.add_argument("--host", default="0.0.0.0", help="network address to listen on (default: all)")
    args = p.parse_args(argv)
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(name)s: %(message)s")
    warn_on_battery()
    try:
        with no_power_saving():
            if args.command == "source":
                run_source(args.address, args.port, args.host)
            else:
                _measure(args)
    except BenchError as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("stopped", file=sys.stderr)
        return 1
    print("finished")
    return 0


def _measure(args: argparse.Namespace) -> None:
    if has_results(args.results) and not (args.append or args.quick):
        raise BenchError(f"{args.results} already has results of several laptops. Remove them, or add to them with --append")
    try:
        laptops = Laptops(args.host, args.port)
    except OSError as e:
        raise BenchError(f"can't listen on port {args.port}: {e.strerror}. Is PeerSync or netcheck still running?") from e
    with contextlib.closing(laptops):
        print(f"waiting for {args.count} laptops on port {laptops.port}...", flush=True)
        laptops.wait_for(args.count, JOIN_S)
        out = WORK / f"laptops-{time.strftime('%Y%m%d-%H%M%S')}"
        print(f"results so far: {out}", flush=True)
        measure(laptops, args.count, args.repeats or (1 if args.quick else 5), args.quick, out)
        laptops.finish()
    if not args.quick:                      # only now: half a measurement must not get into the charts
        add_results(out, args.results)
        print(f"added to {args.results}")


if __name__ == "__main__":
    sys.exit(main())
