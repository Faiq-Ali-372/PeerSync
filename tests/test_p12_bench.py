"""Gate G12: benchmarks and charts (DEVELOPMENT_PLAN.md §10 P12)."""

import contextlib
import csv
import ctypes
import functools
import io
import json
import os
import queue
import signal
import socket
import subprocess
import sys
import threading
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import mock

from bench import launch, plot, rtt_test, run_matrix
from bench.launch import BenchError, SourceProcess, cluster
from bench.make_files import MB, make_file
from bench.run_matrix import FAULT, HETERO, LIMITED, THROUGHPUT_COLUMNS, UNLIMITED, Group, run_group
from peersync.config import Settings
from peersync.events import Event
from tests.helpers import ThreadLeakCheck, sha256_file, slow, wait_until

ROOT = Path(__file__).resolve().parent.parent
SMALL_CHUNKS = Settings(CHUNK_SIZE=64 * 1024, UPLOAD_BURST_S=0.02)
CHARTS = ["throughput_vs_peers", "throughput_vs_size", "speedup_vs_peers", "chunks_per_peer", "rtt_idle_vs_transfer"]
HEADER = ("run_id,timestamp,setup,mode,file_size_bytes,chunk_size,num_sources,upload_limit_bps,repeat,duration_s,"
          "verify_s,throughput_MBps,chunks_per_peer,peer_failures,verified")          # copied from plan §12
RTT_HEADER = "run_id,timestamp,setup,condition,num_peers,seq,rtt_ms"


def port_is_free(port: int) -> bool:
    with socket.socket() as s:
        if os.name == "nt":
            s.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        try:
            s.bind(("127.0.0.1", port))
        except OSError:
            return False
        return True


def row(experiment="E2", size=100 * MB, sources=1, duration=10.0, mode=LIMITED, limit="5000000", repeat=1,
        chunks='{"a":96}', chunk_size=1024 * 1024) -> list[str]:
    return [str(v) for v in (f"{experiment}-x-001", "2026-01-01T00:00:00", "single-pc", mode, size, chunk_size, sources,
                             limit, repeat, duration, 0.1, size / MB / duration, chunks, 0, True)]


class BenchTestCase(unittest.TestCase):

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        self.work = self.tmp / "work"
        check = ThreadLeakCheck()
        check.__enter__()
        self.addCleanup(check.__exit__, None, None, None)

    def write(self, rows: list[list[str]], header: str = HEADER, name="throughput.csv") -> Path:
        path = self.tmp / name
        with open(path, "w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerows([header.split(","), *rows])
        return path

    def rows(self, *rows: list[str]) -> list[dict]:
        return plot.load_throughput(self.write(list(rows)))


@functools.lru_cache
def quick_run() -> SimpleNamespace:
    """The real program with --quick, run once for all tests that look at its results."""
    tmp = TemporaryDirectory()
    unittest.addModuleCleanup(tmp.cleanup)
    folder = Path(tmp.name)
    done = subprocess.run([sys.executable, "-W", "error::ResourceWarning", "-m", "bench.run_matrix", "--quick",
                           "--out", str(folder)], cwd=ROOT, capture_output=True, text=True, timeout=110)
    return SimpleNamespace(folder=folder, code=done.returncode, output=done.stdout + done.stderr)


class TestQuickRun(BenchTestCase):

    @slow
    def test_quick_results(self):
        """G12.1: --quick gives both files with exactly the columns of the plan, complete and verified."""
        quick = quick_run()
        self.assertEqual(quick.code, 0, quick.output)
        for name, header, rows in (("throughput.csv", HEADER, 8 + 1 + 1 + 3 + 2), ("rtt.csv", RTT_HEADER, 20)):
            with open(quick.folder / name, newline="", encoding="utf-8") as f:
                lines = list(csv.reader(f))
            self.assertEqual(",".join(lines[0]), header)
            self.assertEqual(len(lines) - 1, rows, name)
            self.assertTrue(all(len(line) == len(lines[0]) and all(line) for line in lines), f"empty field in {name}")
        rows = plot.load_throughput(quick.folder / "throughput.csv")
        self.assertEqual({r["verified"] for r in rows}, {True})
        self.assertEqual(len({r["run_id"] for r in rows}), len(rows), "run_id is not unique")
        for r in rows:
            chunks = -(-r["file_size_bytes"] // r["chunk_size"])
            self.assertEqual(sum(r["chunks_per_peer"].values()), chunks, r)
            self.assertEqual(len(r["chunks_per_peer"]), r["num_sources"], r)
            self.assertEqual(r["peer_failures"] > 0, r["mode"] == FAULT, r)
            self.assertAlmostEqual(r["throughput_MBps"], plot.throughput(r), delta=0.02 * r["throughput_MBps"])
        with self.subTest("E3: a faster source sends more"):
            (r,) = plot.experiment(rows, "E3")
            self.assertEqual(r["mode"], HETERO)
            self.assertEqual(r["chunks_per_peer"].keys(), r["upload_limit_bps"].keys())
            by_limit = [r["chunks_per_peer"][i] for i in sorted(r["upload_limit_bps"], key=r["upload_limit_bps"].get)]
            self.assertTrue(by_limit[0] < by_limit[1] < by_limit[2], by_limit)
        # Progress comes 5 times a second, and 46 chunks arrive in a second. So the kill comes when 31 to 41
        # of the 62 chunks are done: a third of them from this source, and up to 2 more were on their way.
        with self.subTest("E4: the source is killed near the middle"):
            (r,) = plot.experiment(rows, "E4")
            killed, *others = r["chunks_per_peer"].values()
            self.assertTrue(8 <= killed <= 16 < min(others), r["chunks_per_peer"])

    @slow
    def test_limit_is_kept(self):
        """G12.5: with limits, no run of the quick grid is faster than sources × limit × 1.1."""
        rows = plot.load_throughput(quick_run().folder / "throughput.csv")
        limited = [r for r in rows if r["mode"] != UNLIMITED]
        self.assertEqual(len(limited), 6)
        for r in limited:
            limit = r["upload_limit_bps"]
            total = sum(limit.values()) if isinstance(limit, dict) else limit * r["num_sources"]
            self.assertLessEqual(plot.throughput(r), total / MB * 1.1, r)

    @slow
    def test_charts(self):
        """G12.7: all five charts are drawn from the quick results, with labels and units."""
        quick, charts = quick_run(), self.tmp / "charts"
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            paths = plot.make_charts(quick.folder, charts)
        self.assertEqual([p.name for p in paths], [f"{name}.png" for name in CHARTS])
        for path in paths:
            data = path.read_bytes()
            self.assertEqual(data[:8], b"\x89PNG\r\n\x1a\n")
            self.assertGreater(int.from_bytes(data[16:20], "big"), 900, "width in pixels")
        for name in ("E1", "E2", "E4", "E5", "E6", "E7"):
            self.assertIn(f"\n{name} (", output.getvalue())
        rows, rtt = plot.load_throughput(quick.folder / "throughput.csv"), plot.load_rtt(quick.folder / "rtt.csv")
        labels = {name: [(ax.get_xlabel(), ax.get_ylabel()) for ax in getattr(plot, name)(
            rtt if name.startswith("rtt") else rows).axes] for name in CHARTS}
        self.assertEqual(labels, {
            "throughput_vs_peers": [("Number of sources", "Throughput (MB/s)")] * 2,
            "throughput_vs_size": [("File size (MB)", "Throughput (MB/s)")] * 2,
            "speedup_vs_peers": [("Number of sources", "Speedup T(1) / T(n)")],
            "chunks_per_peer": [("Run", "Chunks sent (number)")],
            "rtt_idle_vs_transfer": [("Condition", "Round-trip time (ms)")]})


class TestRuns(BenchTestCase):

    def files(self, *sizes: int) -> dict[int, Path]:
        return {size: make_file(self.tmp / "files", size) for size in sizes}

    def test_files_are_reproducible(self):
        """G12.1: every computer makes the same files, and an interrupted one is never used."""
        path = make_file(self.tmp, 1000)
        self.assertEqual(path.stat().st_size, 1000)
        self.assertEqual(sha256_file(path), "f42a9a413bf3eb19d306e6b2bf4ca5f9ba40afd956e8374ee07b4029481aa2e0")
        big = make_file(self.tmp, 5_000_000)            # more than one block
        self.assertEqual((big.name, big.stat().st_size, sha256_file(big)), ("random_5MB.bin", 5_000_000, "b341c94c3fac19ce1a12699e64b14410762a91d75fdfb1511e7f6c5f4749304a"))
        path.write_bytes(b"half")                       # a wrong size: made again
        self.assertEqual(sha256_file(make_file(self.tmp, 1000)), "f42a9a413bf3eb19d306e6b2bf4ca5f9ba40afd956e8374ee07b4029481aa2e0")
        with mock.patch("bench.make_files.os.replace", side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            make_file(self.tmp, 2000)
        self.assertFalse((self.tmp / "random_0.002MB.bin").exists())

    @slow
    def test_repeatable(self):
        """G12.6: the same limited configuration measured twice: the means differ by at most 15%."""
        size = 2 * MB
        group = Group("E2", LIMITED, (1 * MB, 1 * MB), (size,), SMALL_CHUNKS)
        files = self.files(size)
        means = [plot.mean_std(r["throughput_MBps"] for _ in range(3) for r in run_group(group, files, self.work))[0]
                 for _ in range(2)]
        self.assertLessEqual(abs(means[0] - means[1]), 0.15 * min(means), means)

    def test_broken_limiter_is_noticed(self):
        """G12.5: if the sources ignore their limit, the run is invalid and gives no result."""
        size, real = 2 * MB, run_matrix.cluster
        group = Group("E2", LIMITED, (1 * MB, 1 * MB), (size,), SMALL_CHUNKS)

        def unlimited(files, limits, *rest):
            return real(files, [None] * len(limits), *rest)

        with mock.patch.object(run_matrix, "cluster", unlimited), self.assertRaisesRegex(BenchError, "invalid run"):
            list(run_group(group, self.files(size), self.work))
        limits = (1 * MB, 3 * MB)
        run_matrix.check_limit({"throughput_MBps": 4.39}, limits)
        run_matrix.check_limit({"throughput_MBps": 9999}, (None, None))
        with self.assertRaises(BenchError):
            run_matrix.check_limit({"throughput_MBps": 4.41}, limits)

    def test_order_and_repeats(self):
        """G12.1: the repeats are spread over the whole time, and no finished result is ever overwritten."""
        order = []

        def fake_group(group, files, work):
            order.append(group.experiment)
            yield dict(setup="single-pc", mode=group.mode, file_size_bytes=1, chunk_size=1, num_sources=1,
                       upload_limit_bps=1, duration_s=1, verify_s=1, throughput_MBps=1, chunks_per_peer='{"a":1}',
                       peer_failures=0, verified=True)

        def measure(append=False):
            with mock.patch.object(run_matrix, "run_group", fake_group), contextlib.redirect_stdout(io.StringIO()):
                run_matrix.run(["E3", "E4"], 2, True, self.tmp / "out", append, self.tmp / "files", self.work)

        path = self.tmp / "out" / "throughput.csv"
        measure()
        self.assertEqual(order, ["E3", "E4"] * 2)
        rows = plot.load_throughput(path)
        self.assertEqual([r["repeat"] for r in rows], [1, 1, 2, 2])
        before = path.read_bytes()
        with self.assertRaisesRegex(BenchError, "already exists"):
            measure()
        self.assertEqual(path.read_bytes(), before)
        measure(append=True)
        self.assertEqual(len(plot.load_throughput(path)), 8)
        self.assertTrue(path.read_bytes().startswith(before))
        path.write_text("other,columns\n")
        with self.assertRaisesRegex(BenchError, "other columns"):
            measure(append=True)
        self.assertEqual(path.read_text(), "other,columns\n")

    @unittest.skipUnless(os.name == "nt" and sys.getwindowsversion().build >= 22000, "only Windows 11 has this mode")
    def test_full_speed_while_measuring(self):
        """G12.1: Windows confirms that it doesn't slow down the benchmark or a source, and may do it again afterwards."""
        kernel32, seen = ctypes.WinDLL("kernel32"), []

        def slowed_down(handle):
            state = (ctypes.c_ulong * 3)(1, 0, 0)
            self.assertTrue(kernel32.GetProcessInformation(ctypes.c_void_p(handle), 4, state, ctypes.sizeof(state)))
            return "never" if list(state) == [1, 1, 0] else "Windows decides" if list(state) == [1, 0, 0] else list(state)

        def run(*args):
            with cluster([make_file(self.tmp, 1000)], [None], SMALL_CHUNKS, self.work) as c:
                seen.extend([slowed_down(-1), slowed_down(int(c.sources[0].process._handle))])

        with mock.patch.object(run_matrix, "run", run), contextlib.redirect_stderr(io.StringIO()), \
                contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(run_matrix.main(["--quick"]), 0)
        self.assertEqual(seen + [slowed_down(-1)], ["never", "never", "Windows decides"])

    def test_power_cable(self):
        """G12.1: if the power cable is plugged in or out, the benchmark stops and doesn't mix the results."""
        tiny = run_matrix.experiments(quick=True)
        for experiment, file in (("E1", "throughput.csv"), ("E5", "rtt.csv")):
            out = self.tmp / experiment

            def measure(quick):
                with contextlib.redirect_stdout(io.StringIO()), \
                        mock.patch.object(run_matrix, "experiments", lambda quick: tiny), \
                        mock.patch.object(run_matrix, "on_battery", mock.Mock(side_effect=[True, True] + [False] * 9)):
                    run_matrix.run([experiment], 2, quick, out / str(quick), False, self.tmp / "files", self.work)

            with self.subTest(experiment):
                with self.assertRaisesRegex(BenchError, "power cable"):
                    measure(quick=False)
                self.assertGreater(len((out / "False" / file).read_text().splitlines()), 1, "the first group was measured")
                measure(quick=True)                     # these results are never compared, so nothing stops

    @unittest.skipUnless(os.name == "nt", "only Windows is asked to stay awake")
    def test_stays_awake_only_while_measuring(self):
        """G12.1: Windows confirms that it won't sleep during the run, and may sleep again after it, also after an error."""
        set_state, seen = ctypes.WinDLL("kernel32").SetThreadExecutionState, []
        set_state.restype = ctypes.c_uint

        def run(*args):                                 # the call returns the state from before it
            seen.append(set_state(ctypes.c_uint(0x80000001)))
            raise BenchError("stop")

        with mock.patch.object(run_matrix, "run", run), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(run_matrix.main(["--quick"]), 1)
        self.assertEqual([hex(s) for s in seen + [set_state(ctypes.c_uint(0x80000000))]], ["0x80000001", "0x80000000"])

    def test_wrong_arguments(self):
        """G12.1: a wrong number of repeats or an unknown experiment is refused before anything is measured."""
        for argv in (["--repeats", "0"], ["--repeats", "-1"], ["--repeats", "x"], ["--experiments", "E9"]):
            with self.subTest(argv), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as e:
                run_matrix.main(argv)
            self.assertEqual(e.exception.code, 2)

    def test_failed_download_gives_no_row(self):
        """G12.1: if all sources die, the run ends with an error and not with a wrong row."""
        size = 2 * MB
        real_kill = SourceProcess.kill
        with mock.patch.object(SourceProcess, "kill", lambda s: [real_kill(x) for x in clusters[0].sources]):
            clusters, real = [], run_matrix.cluster

            @contextlib.contextmanager
            def remember(*args):
                with real(*args) as c:
                    clusters.append(c)
                    yield c

            group = Group("E4", FAULT, (1 * MB,) * 2, (size,), SMALL_CHUNKS)
            with mock.patch.object(run_matrix, "cluster", remember), self.assertLogs("peersync", "WARNING"), \
                    self.assertRaisesRegex(BenchError, "failed"):
                list(run_group(group, self.files(size), self.work))


class TestRtt(BenchTestCase):

    def test_more_than_one_download(self):
        """G12.1: if one download is too short for all messages, more follow until there are enough."""
        file, starts, real = make_file(self.tmp, 2 * MB), [], rtt_test.cluster

        def count(*args):
            starts.append(args)
            return real(*args)

        with mock.patch.object(rtt_test, "cluster", count):
            delays = rtt_test.measure(file, 2, 60, Settings(CHUNK_SIZE=16 * 1024), self.work)
        self.assertEqual({k: len(v) for k, v in delays.items()}, {"idle": 60, "during_transfer": 60})
        self.assertGreater(len(starts), 1)
        self.assertTrue(all(0 < ms < 1000 for v in delays.values() for ms in v), delays)

    def test_only_messages_during_the_transfer_count(self):
        """G12.1: a message answered after the last chunk is not counted as 'during the download'."""
        def progress(done):
            return Event("transfer_progress", dict(transfer_id="t", done_chunks=done, total_chunks=3))

        def ack(msg_id, rtt_ms):
            return Event("message_acked", dict(msg_id=msg_id, peer_id="p", rtt_ms=rtt_ms))

        def ask(events, transfer_id="t", msg_id="m"):
            c = SimpleNamespace(node=SimpleNamespace(events=queue.Queue()))
            for event in events:
                c.node.events.put(event)
            return rtt_test._next_event(c, transfer_id, msg_id)

        self.assertEqual(ask([progress(1), ack("other", 9), progress(2), ack("m", 5)]), 5)
        self.assertIsNone(ask([progress(2), progress(3), ack("m", 5)]))
        self.assertEqual(ask([progress(1)], msg_id=None), 0)
        self.assertIsNone(ask([progress(3)], msg_id=None))
        self.assertEqual(ask([progress(3), ack("m", 5)], transfer_id=None), 5, "idle: other downloads don't matter")
        with self.assertRaisesRegex(BenchError, "failed: gone"):
            ask([Event("transfer_failed", dict(transfer_id="t", reason="gone"))])
        with self.assertRaisesRegex(BenchError, "all its sources are lost"):
            ask([progress(1), Event("transfer_waiting", dict(transfer_id="t", timeout_s=120)), ack("m", 5)])

    def test_waiting_download_does_not_count(self):
        """G12.5: if all sources are lost, the run fails at once, although the download itself would go on later."""
        done = Event("transfer_done", dict(transfer_id="t", path="x", duration_s=1.0))
        node = SimpleNamespace(events=queue.Queue(), download=lambda file_id: "t")
        for event in (Event("transfer_waiting", dict(transfer_id="other", timeout_s=120)),
                      Event("transfer_waiting", dict(transfer_id="t", timeout_s=120)), done):
            node.events.put(event)
        with self.assertRaisesRegex(run_matrix.DownloadFailed, "all its sources are lost"):
            run_matrix.download(SimpleNamespace(node=node, file_ids={"f": "x"}, sources=[]), "f")
        self.assertEqual(node.events.get_nowait(), done, "it stopped at the event of its own download")

    def test_file_too_small(self):
        """G12.1: a download without a single message in it ends with an error, not in an endless loop."""
        file = make_file(self.tmp, 1000)
        with self.assertRaisesRegex(BenchError, "too small"):
            rtt_test.measure(file, 1, 2, SMALL_CHUNKS, self.work)


class TestCleanup(BenchTestCase):

    def check_gone(self, sources):
        self.assertTrue(sources)
        for s in sources:
            self.assertIsNotNone(s.process.poll(), f"{s.name} still runs")
            self.assertTrue(port_is_free(s.port), f"port {s.port} is still in use")
        self.assertEqual(list(self.work.iterdir()), [], "folders are left")

    def open(self):
        return cluster([make_file(self.tmp, 1000)], [None, None], SMALL_CHUNKS, self.work)

    def test_normal_end(self):
        """G12.4: after a normal end, no process, port or folder is left, and every source ended by itself."""
        with self.open() as c:
            self.assertEqual([s.process.poll() for s in c.sources], [None, None])
            self.assertFalse(any(port_is_free(s.port) for s in c.sources), "the check for free ports doesn't work")
        self.check_gone(c.sources)
        self.assertEqual([s.process.returncode for s in c.sources], [0, 0], "not killed")

    def test_error(self):
        """G12.4: the same after an error in the middle."""
        with self.assertRaisesRegex(ZeroDivisionError, "forced"):
            with self.open() as c:
                raise ZeroDivisionError("forced")
        self.check_gone(c.sources)

    def test_error_while_starting(self):
        """G12.4: if the second source can't start, the first one is stopped too."""
        started, real = [], subprocess.Popen

        def popen(*args, **kwargs):
            if started:
                raise OSError("no more processes")
            started.append(real(*args, **kwargs))
            return started[-1]

        with mock.patch.object(launch.subprocess, "Popen", popen), self.assertRaisesRegex(OSError, "no more"):
            with self.open():
                self.fail("must not start")
        self.assertIsNotNone(started[0].poll())
        self.assertEqual(list(self.work.iterdir()), [])

    def test_ctrl_c(self):
        """G12.4: the same after Ctrl+C, which also ends a long wait quickly."""
        with self.assertRaises(KeyboardInterrupt):
            with self.open() as c:
                timer = threading.Timer(0.3, signal.raise_signal, [signal.SIGINT])
                timer.start()
                self.addCleanup(timer.join, 5)
                t0 = time.monotonic()
                launch.next_event(SimpleNamespace(events=queue.Queue()), 8, "an event that never comes")
        self.check_gone(c.sources)
        self.assertLess(time.monotonic() - t0, 6, "the wait was not interrupted")

    def test_source_that_does_not_stop(self):
        """G12.4: a source that ignores the end is killed."""
        process = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"], stdin=subprocess.PIPE,
                                   stdout=subprocess.PIPE)
        with mock.patch.object(launch, "STOP_S", 1):
            launch._stop_sources([SourceProcess("stubborn", self.tmp, None, process)])
        self.assertNotIn(process.returncode, (None, 0))

    def test_source_that_does_not_start(self):
        """G12.4: a source that ends before it is ready gives a clear error at once."""
        process = subprocess.Popen([sys.executable, "-c", ""], stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        source = SourceProcess("broken", self.tmp, None, process)
        self.addCleanup(launch._stop_sources, [source])
        with self.assertRaisesRegex(BenchError, "broken did not start"):
            source.wait_ready()

    def test_benchmark_is_killed(self):
        """G12.4: even if the benchmark program itself is killed, its sources end by themselves."""
        make_file(self.tmp, 1000)
        program = ("import sys, json, pathlib; from bench.launch import cluster\n"
                   "with cluster([pathlib.Path(sys.argv[1])], [None, None], work=pathlib.Path(sys.argv[2])) as c:\n"
                   "    print(json.dumps([s.port for s in c.sources]), flush=True); sys.stdin.read()\n")
        with subprocess.Popen([sys.executable, "-c", program, str(self.tmp / "random_0.001MB.bin"), str(self.work)], cwd=ROOT,
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE) as process:
            ports = json.loads(process.stdout.readline())
            self.assertEqual([port_is_free(p) for p in ports], [False, False])
            process.kill()
        wait_until(lambda: all(map(port_is_free, ports)), 10, "the sources to end")

        def folder_is_free():                           # Windows can't delete the logs and folders of a running node
            try:
                for folder in self.work.iterdir():
                    folder.rename(folder.with_name("free"))
                return True
            except OSError:
                return False

        wait_until(folder_is_free, 10, "the processes to end")


class TestCsvCheck(BenchTestCase):

    def test_good_files(self):
        """G12.2: correct files are accepted, and the values get their types."""
        a, b = self.rows(row(), row("E3", mode=HETERO, sources=2, limit='{"a":2000000,"b":5000000}', chunks='{"a":1,"b":0}'))
        self.assertEqual((a["file_size_bytes"], a["duration_s"], a["upload_limit_bps"], a["chunks_per_peer"], a["verified"]),
                         (100 * MB, 10.0, 5e6, {"a": 96}, True))
        self.assertEqual(b["upload_limit_bps"], {"a": 2000000, "b": 5000000})
        path = self.write([["E5-1", "t", "single-pc", "idle", "3", "1", "0.5"]], RTT_HEADER)
        self.assertEqual(plot.load_rtt(path)[0]["rtt_ms"], 0.5)

    def test_bad_files(self):
        """G12.2: a renamed, missing or moved column, a wrong value or verified=False is rejected."""
        good, columns = row(), HEADER.split(",")

        def with_value(column, value):
            return [value if c == column else v for c, v in zip(columns, good)]

        bad = {
            "renamed column": ([good], HEADER.replace("duration_s", "duration")),
            "missing column": ([good[:9] + good[10:]], HEADER.replace("duration_s,", "")),
            "other order": ([good], HEADER.replace("setup,mode", "mode,setup")),
            "extra column": ([good + ["1"]], HEADER + ",x"),
            "short line": ([good, good[:-1]], HEADER),
            "long line": ([good + ["1"]], HEADER),
            "no results": ([], HEADER),
        }
        for column, values in {
            "duration_s": ["fast", "", "0", "-1", "nan", "inf"], "verified": ["False", "true", "", "1"],
            "file_size_bytes": ["0", "1.5", "x"], "num_sources": ["0", "two"], "mode": ["LIMITED", ""],
            "setup": ["my pc"], "chunks_per_peer": ["96", "{}", "[1]", '{"a":-1}', '{"a":"1"}', '{"a":true}', "{a:1}"],
            "upload_limit_bps": ["-1", "none", "{}"], "throughput_MBps": ["0", "inf"], "run_id": [""],
        }.items():
            for value in values:
                bad[f"{column}={value!r}"] = ([good, with_value(column, value)], HEADER)
        for what, (rows, header) in bad.items():
            with self.subTest(what), self.assertRaises(plot.CsvError):
                plot.load_throughput(self.write(rows, header))
        with self.assertRaises(plot.CsvError):
            plot.load_throughput(self.tmp / "missing.csv")
        with self.assertRaises(plot.CsvError):
            plot.load_rtt(self.write([["E5-1", "t", "single-pc", "busy", "3", "1", "0.5"]], RTT_HEADER))

    def test_error_names_the_place(self):
        """G12.2: the message says which line and which column is wrong."""
        bad = row()
        bad[9] = "fast"
        with self.assertRaisesRegex(plot.CsvError, r"throughput\.csv, line 3, duration_s: .*fast"):
            self.rows(row(), bad)
        errors = io.StringIO()
        with contextlib.redirect_stderr(errors), contextlib.redirect_stdout(io.TextIOWrapper(io.BytesIO())):
            self.assertEqual(plot.main(["--raw", str(self.tmp), "--charts", str(self.tmp / "c")]), 1)
        self.assertIn("line 3", errors.getvalue())
        self.assertFalse((self.tmp / "c").exists(), "no chart from wrong data")


class TestMaths(BenchTestCase):

    def test_formulas(self):
        """G12.3: throughput, speedup, efficiency, mean and standard deviation match values worked out by hand."""
        self.assertEqual(plot.throughput(self.rows(row(size=250 * MB, duration=20))[0]), 12.5)
        self.assertEqual(plot.mean_std([2, 4, 4, 4, 5, 5, 7, 9]), (5, (32 / 7) ** 0.5))      # n - 1, not n
        self.assertEqual(plot.mean_std(iter([3.0])), (3, 0))
        s = plot.speedup({1: [9, 11], 2: [5, 5], 4: [2, 3]})
        self.assertEqual(s, {1: 1, 2: 2, 4: 4})                                 # mean times 10, 5 and 2.5
        self.assertEqual(plot.efficiency({1: 1, 2: 1.5, 4: 2}), {1: 1, 2: 0.75, 4: 0.5})

    def test_charts_show_the_means(self):
        """G12.3: the points in the charts are the right means of the right runs."""
        def runs(experiment, mode, limit, times):
            return [row(experiment, size * MB, n, t, mode, limit, repeat, chunks='{"a":1}')
                    for (size, n), ts in times.items() for repeat, t in enumerate(ts, 1)]

        rows = self.rows(*runs("E2", LIMITED, "5000000", {(10, 1): [2, 2], (10, 2): [1, 1], (100, 1): [20, 20], (100, 2): [8, 12]}),
                         *runs("E1", UNLIMITED, "0", {(10, 1): [0.1], (10, 2): [0.1], (100, 1): [0.4], (100, 2): [0.5]}),
                         *runs("E6", UNLIMITED, "0", {(100, 2): [50]}))         # must not get into the E1 lines

        def lines(ax):
            shown = {}
            for container in ax.containers:
                x, y = container.lines[0].get_data()
                shown[container.get_label()] = [(float(a), round(float(b), 6)) for a, b in zip(x, y)]
            return shown

        limited, unlimited = plot.throughput_vs_peers(rows).axes
        # 100 MB with 2 sources: 12.5 and 8.333 MB/s
        self.assertEqual(lines(limited), {"10 MB": [(1, 5), (2, 10)], "100 MB": [(1, 5), (2, 10.416667)]})
        self.assertEqual(lines(unlimited), {"10 MB": [(1, 100), (2, 100)], "100 MB": [(1, 250), (2, 200)]})
        limited, _ = plot.throughput_vs_size(rows).axes
        self.assertEqual(lines(limited), {"1 source": [(10, 5), (100, 5)], "2 sources": [(10, 10), (100, 10.416667)]})
        (ax,) = plot.speedup_vs_peers(rows).axes
        shown = {line.get_label(): [round(float(v), 6) for v in line.get_ydata()] for line in ax.get_lines()}
        self.assertEqual(shown, {"ideal: n sources, n times as fast": [1, 2], "Upload limit 5 MB/s per source": [1, 2],
                                 "No limit (all nodes on one PC)": [1, 0.8]})

    def test_chunks_chart(self):
        """G12.3: in the E3 chart, every source has the colour of its limit, in whatever order the runs name them."""
        rows = self.rows(row("E3", mode=HETERO, limit='{"a":2e6,"b":8e6}', chunks='{"a":20,"b":80}'),
                         row("E3", mode=HETERO, limit='{"d":8e6,"c":2e6}', chunks='{"d":70,"c":30}', repeat=2))
        (ax,) = plot.chunks_per_peer(rows).axes
        self.assertEqual([[bar.get_height() for bar in c] for c in ax.containers], [[20, 30], [80, 70]])
        self.assertEqual([[bar.get_y() for bar in c] for c in ax.containers], [[0, 0], [20, 30]])
        self.assertIn("2 MB/s (25% of the chunks, 20% of the total limit)", ax.containers[0].get_label())

    def test_tables(self):
        """G12.3: the table compares E4 with the same download without a failure, and keeps E7 apart."""
        text = plot.tables(self.rows(
            row(size=250 * MB, sources=3, duration=16), row(size=250 * MB, sources=3, duration=18),
            row(size=250 * MB, sources=2, duration=99),
            row("E4", 250 * MB, 3, 21, FAULT), row("E4", 250 * MB, 3, 22, FAULT, repeat=2),
            row("E7-1", 250 * MB, 3, 2.5, UNLIMITED, "0"), row("E7-2", 250 * MB, 3, 1.25, UNLIMITED, "0")))
        self.assertIn("2 of 2 downloads complete and verified, 21.50 ± 0.71 s; without a failure 17.00 ± 1.41 s, so +4.50 s", text)
        self.assertRegex(text, r"\n +1 +100\.00 ± 0\.00 MB/s\n +2 +200\.00 ± 0\.00 MB/s")


if __name__ == "__main__":
    unittest.main()
