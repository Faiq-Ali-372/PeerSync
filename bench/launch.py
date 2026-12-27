"""Start N local nodes as subprocesses and always stop them (plan §12).

Every source is a process of its own, like on separate computers: with its own memory, its
own Python lock (GIL) and its own folder. The receiver is a node inside the benchmark program,
so its events can be read directly.

No source may survive the benchmark. There are three safety nets:
- cluster() stops them in `finally`, so also after an error or Ctrl+C
- a source that doesn't stop in time is killed
- a source ends by itself when its input closes. Windows closes it even if the benchmark
  program was killed and could not clean up at all
"""

import argparse
import contextlib
import dataclasses
import json
import logging
import os
import queue
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Callable, Iterator, Sequence

from peersync.app import build_node, set_full_speed
from peersync.config import Settings
from peersync.events import Event
from peersync.node import Node

ROOT = Path(__file__).resolve().parent.parent
WORK = ROOT / "nodes" / "bench"             # folders of the nodes; removed after each group of runs
HOST = "127.0.0.1"
START_S = 60                                # for a source to start and hash its files
CTRL_C_S = 0.25                             # how long Ctrl+C may take to have an effect
STOP_S = 15                                 # for all sources to stop, before they are killed


class BenchError(Exception):
    """The benchmark can't go on, or a result can't be trusted."""


@dataclasses.dataclass
class SourceProcess:
    name: str
    folder: Path
    limit: float | None                     # bytes per second
    process: subprocess.Popen
    node_id: str = ""
    port: int = 0
    _first_line: queue.SimpleQueue = dataclasses.field(default_factory=queue.SimpleQueue)

    def wait_ready(self) -> None:
        """Wait until the node runs and is connected to the receiver."""
        # A pipe can't be read with a time limit, so a thread reads it and passes the line on.
        threading.Thread(target=lambda: self._first_line.put(self.process.stdout.readline()),
                         name=f"ready-{self.name}", daemon=True).start()
        try:
            ready = json.loads(get(self._first_line, START_S))
        except (queue.Empty, ValueError) as e:
            raise BenchError(f"{self.name} did not start. See the messages above") from e
        self.node_id, self.port = ready["node_id"], ready["port"]

    def kill(self) -> None:
        """End it at once, without a goodbye: what a crash or a pulled cable looks like."""
        self.process.kill()


@dataclasses.dataclass
class Cluster:
    node: Node                              # the receiver
    sources: list                           # SourceProcess, or Laptop in laptops.py; both have a node_id
    file_ids: dict[str, str]                # file name -> file ID


@contextlib.contextmanager
def cluster(files: Sequence[Path], limits: Sequence[float | None], settings: Settings = Settings(),
            work: Path = WORK) -> Iterator[Cluster]:
    """A receiver and one source per entry of `limits`, all connected. Every source has all files."""
    work.mkdir(parents=True, exist_ok=True)
    folder = Path(tempfile.mkdtemp(dir=work))
    sources: list[SourceProcess] = []
    node = build_node("receiver", 0, str(folder / "receiver"), host=HOST, settings=settings)
    try:
        node.start()
        for number, limit in enumerate(limits, 1):
            _start_source(sources, folder, f"source{number}", limit, files, node.port, settings)
        for source in sources:
            source.wait_ready()
        yield Cluster(node, sources, wait_for_files(node, {s.node_id for s in sources}, files))
    finally:
        try:
            node.stop()                     # first, or the sources would try to reach it again
        finally:
            _stop_sources(sources)
            shutil.rmtree(folder, ignore_errors=True)


def wait_for_files(node: Node, source_ids: set[str], files: Sequence[Path]) -> dict[str, str]:
    """Wait until every source has announced every file. Returns file name -> file ID."""
    file_ids: dict[str, str] = {}

    def all_announced() -> bool:
        holders = {f.name: set(f.holders) for f in node.remote_files()}
        file_ids.update({f.name: f.file_id for f in node.remote_files()})
        return all(holders.get(path.name) == source_ids for path in files)

    wait_for(node, all_announced, START_S, "every source to announce its files")
    return file_ids


def wait_for(node: Node, cond: Callable[[], bool], timeout: float, what: str) -> None:
    """Check the condition again after every event of the node, until it is true."""
    end = time.monotonic() + timeout
    while not cond():
        next_event(node, max(0.0, end - time.monotonic()), what)


def next_event(node: Node, timeout: float, what: str) -> Event:
    try:
        return get(node.events, timeout)
    except queue.Empty:
        raise BenchError(f"gave up waiting for {what}") from None


def get(waiting: queue.Queue | queue.SimpleQueue, timeout: float):
    """queue.get() with a time limit, in short steps: Windows handles Ctrl+C only between them."""
    end = time.monotonic() + timeout
    while True:
        left = max(0.0, end - time.monotonic())
        try:
            return waiting.get(timeout=min(CTRL_C_S, left))
        except queue.Empty:
            if left <= CTRL_C_S:
                raise


def _start_source(sources: list[SourceProcess], folder: Path, name: str, limit: float | None,
                  files: Sequence[Path], receiver_port: int, settings: Settings) -> None:
    folder /= name
    (folder / "shared").mkdir(parents=True)
    for path in files:
        link_file(path, folder / "shared" / path.name)
    command = [sys.executable, "-m", "bench.launch", "--name", name, "--dir", str(folder),
               "--connect", str(receiver_port), "--settings", json.dumps(dataclasses.asdict(settings))]
    if limit is not None:
        command += ["--upload-limit", repr(limit)]
    # Its own process group: Ctrl+C reaches only the benchmark, which then stops the sources in order.
    own_group = ({"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP} if os.name == "nt"
                 else {"start_new_session": True})
    process = subprocess.Popen(command, cwd=ROOT, stdin=subprocess.PIPE, stdout=subprocess.PIPE, **own_group)
    sources.append(SourceProcess(name, folder, limit, process))


def link_file(path: Path, target: Path) -> None:
    """The same file under a second name. It needs no space, unlike a copy for every source."""
    try:
        os.link(path, target)
    except OSError:                         # another drive, or one that has no links
        shutil.copyfile(path, target)


def _stop_sources(sources: list[SourceProcess]) -> None:
    try:
        for source in sources:
            with contextlib.suppress(OSError):          # it has already ended
                source.process.stdin.close()            # the source sees this and stops
        end = time.monotonic() + STOP_S
        for source in sources:
            with contextlib.suppress(subprocess.TimeoutExpired):
                source.process.wait(max(0.0, end - time.monotonic()))
    finally:                                # also after a second Ctrl+C
        for source in sources:
            if source.process.poll() is None:
                source.process.kill()
            source.process.wait(STOP_S)
            source.process.stdout.close()


def run_source(argv: list[str] | None = None) -> None:
    """The program of a source process."""
    p = argparse.ArgumentParser(prog="bench.launch")
    p.add_argument("--name", required=True)
    p.add_argument("--dir", required=True)
    p.add_argument("--connect", required=True, type=int)
    p.add_argument("--settings", required=True, type=json.loads)
    p.add_argument("--upload-limit", type=float)
    args = p.parse_args(argv)
    logging.basicConfig(level=logging.WARNING, format=f"{args.name}: %(levelname)s %(name)s: %(message)s")
    set_full_speed(True)                    # or Windows may run it at half the speed on battery
    node = build_node(args.name, 0, args.dir, host=HOST, upload_limit_bps=args.upload_limit,
                      settings=Settings(**args.settings))
    try:
        node.start()
        node.connect(HOST, args.connect)
        print(json.dumps({"node_id": node.node_id, "port": node.port}), flush=True)
        sys.stdin.read()                    # returns when the benchmark closes the pipe or is gone
    finally:
        node.stop()


if __name__ == "__main__":
    run_source()
