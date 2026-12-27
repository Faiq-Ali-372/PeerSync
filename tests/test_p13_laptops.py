"""Gate G13.7: the benchmark for several laptops, tested on one PC (plan §10 P13, §12)."""

import contextlib
import csv
import io
import json
import os
import socket
import subprocess
import sys
import threading
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock

from bench import laptops, plot
from bench.laptops import HELLO, Laptops, Link, laptop_groups, run_source
from bench.launch import BenchError
from bench.make_files import FOLDER, MB, make_file
from bench.run_matrix import LIMITED, THROUGHPUT_COLUMNS, UNLIMITED, Group
from peersync.config import Settings
from tests.helpers import ThreadLeakCheck, free_port, slow, wait_until

ROOT = Path(__file__).resolve().parent.parent
HOST = "127.0.0.1"
SETTINGS = Settings(CHUNK_SIZE=64 * 1024, UPLOAD_BURST_S=0.02)
HEADER = ("run_id,timestamp,setup,mode,file_size_bytes,chunk_size,num_sources,upload_limit_bps,repeat,duration_s,"
          "verify_s,throughput_MBps,chunks_per_peer,peer_failures,verified")          # copied from plan §12


def group(sources: int = 1, limit: float | None = None) -> Group:
    return Group("E2" if limit else "E1", LIMITED if limit else UNLIMITED, (limit,) * sources, (2 * MB,), SETTINGS)


class LaptopTestCase(unittest.TestCase):

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        self.work, self.results = self.tmp / "work", self.tmp / "results"
        check = ThreadLeakCheck()
        check.__enter__()
        self.addCleanup(check.__exit__, None, None, None)
        self.nodes = []                     # of all sources, in the order in which they started
        self.out = io.StringIO()
        redirect = contextlib.redirect_stdout(self.out)
        redirect.__enter__()
        self.addCleanup(redirect.__exit__, None, None, None)

        real = laptops._source_node

        @contextlib.contextmanager
        def remember(*args):
            with real(*args) as node:
                self.nodes.append(node)
                yield node

        self.patch("_source_node", remember)

    def patch(self, name: str, value) -> None:
        patch = mock.patch.object(laptops, name, value)
        patch.start()
        self.addCleanup(patch.stop)

    def in_thread(self, fn, *args):
        """Returns a function that waits for the end and gives the result or the error."""
        result = []

        def run():
            try:
                result.append(fn(*args))
            except BaseException as e:
                result.append(e)

        thread = threading.Thread(target=run)
        thread.start()

        def wait():
            thread.join(20)
            self.assertFalse(thread.is_alive(), "it did not end")
            return result[0]

        self.addCleanup(thread.join, 20)
        return wait

    def source(self, port: int):
        """Another laptop. Its files are in a folder of its own, as in reality."""
        self.count = getattr(self, "count", 0) + 1
        return self.in_thread(run_source, HOST, port, HOST, self.tmp / f"files{self.count}", self.work)

    def laptops(self, count: int, kind=Laptops):
        """The measuring computer with `count` connected laptops. Returns also their results."""
        computer = kind(HOST, 0)
        self.addCleanup(computer.close)
        ends = []
        for n in range(1, count + 1):
            ends.append(self.source(computer.port))
            wait_until(lambda: self.accept(computer, n), 5, "the laptop connects")
        return computer, ends

    @staticmethod
    def accept(computer: Laptops, count: int) -> bool:
        with contextlib.suppress(OSError):
            sock, (address, _) = computer._listener.accept()
            computer._greet(Link(sock, address), count)
        return len(computer.links) == count

    def files(self) -> dict[int, Path]:
        return {2 * MB: make_file(self.tmp / "files", 2 * MB)}

    def assert_clean(self) -> None:
        self.assertEqual(list(self.work.iterdir()) if self.work.exists() else [], [], "a node left its folder behind")
        self.assertTrue(all(node.stopping.is_set() for node in self.nodes), "a source node still runs")


class TestProgram(LaptopTestCase):

    @slow
    def test_real_programs(self):
        """G13.7: three real programs: complete rows, the right sources and limits, and all of them end."""
        for size in (2 * MB, 4 * MB):       # here, both sources use this folder. They must not create a file at once
            make_file(FOLDER, size)
        port, folders = free_port(), set((ROOT / "nodes" / "bench").glob("*"))

        def start(*args: str) -> subprocess.Popen:
            process = subprocess.Popen([sys.executable, "-m", "bench.laptops", *args, "--host", HOST, "--port", str(port)],
                                       cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            self.addCleanup(lambda: (process.kill(), process.communicate(timeout=10)))
            return process

        main = start("measure", "2", "--quick", "--results", str(self.results))
        self.assertIn("waiting for 2 laptops", self.first_line(main))
        sources = [start("source", HOST) for _ in range(2)]
        output = main.communicate(timeout=60)[0]
        self.assertEqual(main.returncode, 0, output)
        for source in sources:
            text = source.communicate(timeout=20)[0]
            self.assertEqual((source.returncode, text.splitlines()[-1]), (0, "finished"), text)

        (new,) = set((ROOT / "nodes" / "bench").glob("*")) - folders
        with open(new / "throughput.csv", newline="", encoding="utf-8") as f:
            self.assertEqual(f.readline().strip(), HEADER)
        rows = plot.load_throughput(new / "throughput.csv")
        self.assertEqual([(r["run_id"][:2], r["num_sources"], r["file_size_bytes"] // MB) for r in rows],
                         [(e, n, size) for n in (1, 2) for e in ("E2", "E1") for size in (2, 4)])
        self.assertEqual(len({r["run_id"] for r in rows}), len(rows))
        for r in rows:
            self.assertEqual((r["setup"], r["peer_failures"], r["repeat"]), ("multi-pc", 0, 1), r)
            self.assertEqual(len(r["chunks_per_peer"]), r["num_sources"], r)
            self.assertEqual(sum(r["chunks_per_peer"].values()), -(-r["file_size_bytes"] // r["chunk_size"]), r)
            if r["mode"] == LIMITED:        # 1 MB/s for each source: neither faster nor much slower
                self.assertGreater(min(r["chunks_per_peer"].values()), 0, r)
                self.assertTrue(0.8 <= plot.throughput(r) / r["num_sources"] <= 1.1, r)
            else:
                # Here one source may send everything: 2 MB take 25 ms, less than the second one needs to start.
                self.assertGreater(plot.throughput(r), 5, "a limit is still there")
        self.assertFalse(self.results.exists(), "quick results are no measurements")
        (new / "throughput.csv").unlink()
        new.rmdir()

    def first_line(self, process: subprocess.Popen) -> str:
        """Skips the warning about the battery."""
        lines = []
        wait = self.in_thread(lambda: next((line for line in iter(process.stdout.readline, "") if lines.append(line)
                                            or "waiting" in line), "".join(lines)))
        return wait()


class TestMeasure(LaptopTestCase):

    def main(self, *args: str, plan=None):
        """Run `measure` in a thread, with small groups. Returns the function that waits for its exit code."""
        self.patch("laptop_groups", lambda quick, count: plan or [group(n) for n in range(1, count + 1)])
        self.patch("WORK", self.work)
        self.patch("FOLDER", self.tmp / "files")
        self.patch("on_battery", lambda: False)
        self.patch("check_power", lambda battery: None)
        real = laptops.measure
        self.patch("measure", lambda *a: real(*a, self.tmp / "files", self.work))
        self.errors = io.StringIO()
        self.enterContext_(contextlib.redirect_stderr(self.errors))
        self.enterContext_(mock.patch("logging.basicConfig"))
        port = free_port()
        end = self.in_thread(laptops.main, ["measure", *args, "--host", HOST, "--port", str(port),
                                            "--results", str(self.results)])
        return port, end

    def enterContext_(self, context) -> None:       # unittest has this only from Python 3.11 on
        context.__enter__()
        self.addCleanup(context.__exit__, None, None, None)

    def csv_text(self) -> str:
        return (self.results / "throughput.csv").read_text(encoding="utf-8")

    def test_results_are_added(self):
        """G13.7: finished rows go to the shared results; earlier rows stay, and nothing is added twice by mistake."""
        self.results.mkdir()
        old = HEADER + "\nE1-x-001,t,single-pc,unlimited,1000000,65536,1,0,1,1.0,0.1,1.0,\"{\"\"a\"\": 16}\",0,True\n"
        (self.results / "throughput.csv").write_text(old, encoding="utf-8")
        port, end = self.main("2", "--repeats", "2")
        wait_until(lambda: "waiting for 2" in self.out.getvalue(), 5, "it listens")
        sources = [self.source(port) for _ in range(2)]
        self.assertEqual(end(), 0, self.errors.getvalue())
        self.assertEqual([s() for s in sources], [None, None])
        self.assertTrue(self.csv_text().startswith(old))
        rows = plot.load_throughput(self.results / "throughput.csv")[1:]
        self.assertEqual([(r["setup"], r["repeat"], r["num_sources"]) for r in rows],
                         [("multi-pc", repeat, n) for repeat in (1, 2) for n in (1, 2)])
        before = self.csv_text()
        _, end = self.main("1")
        self.assertEqual(end(), 1)          # at once, without waiting for a laptop
        self.assertIn("--append", self.errors.getvalue())
        self.assertEqual(self.csv_text(), before)

    def test_wrong_results_file(self):
        """G13.7: a results file with other columns is noticed before the measurement, not after it."""
        self.results.mkdir()
        (self.results / "throughput.csv").write_text("a,b\n1,2\n", encoding="utf-8")
        _, end = self.main("1", "--append")
        self.assertEqual(end(), 1)
        self.assertIn("other columns", self.errors.getvalue())

    def test_lost_laptop(self):
        """G13.7: a laptop disappears in the middle: an error on both sides, and the results stay unchanged."""
        port, end = self.main("2", "--repeats", "50")
        wait_until(lambda: "waiting for 2" in self.out.getvalue(), 5, "it listens")
        good = self.source(port)
        with socket.create_connection((HOST, port), 5) as sock:
            bad = Link(sock, HOST)
            bad.send(HELLO)
            bad.read(20)                    # the command to start its node: now it is needed, and leaves
        self.assertEqual(end(), 1)
        self.assertIn("lost the connection", self.errors.getvalue())
        self.assertIsInstance(good(), BenchError)
        self.assertFalse(self.results.exists())
        self.assertGreater(len(list(self.work.glob("laptops-*/throughput.csv"))), 0, "finished rows must be kept")
        self.assertTrue(all(node.stopping.is_set() for node in self.nodes))

    def test_wrong_arguments(self):
        """G13.7: 0, 5 or no laptops, or no address, are refused."""
        for argv in (["measure"], ["measure", "0"], ["measure", "5"], ["measure", "x"], ["source"], []):
            with self.subTest(argv), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as e:
                laptops.main(argv)
            self.assertEqual(e.exception.code, 2)

    def test_plan(self):
        """G13.7: the runs of the plan: E2 and E1 with 1 to N laptops, taking turns, and three sizes."""
        groups = laptop_groups(False, 3)
        self.assertEqual([(g.experiment, g.mode, g.limits) for g in groups],
                         [x for n in (1, 2, 3) for x in (("E2", LIMITED, (5 * MB,) * n), ("E1", UNLIMITED, (None,) * n))])
        self.assertEqual({g.sizes for g in groups}, {(10 * MB, 100 * MB, 250 * MB)})
        self.assertEqual({(g.settings.CHUNK_SIZE, g.settings.UPLOAD_BURST_S) for g in groups}, {(1024 * 1024, 0.02)})


class TestFailures(LaptopTestCase):

    def cluster_with_failure(self, sources: int, failures: int):
        """In the first `failures` runs, the last source stops in the middle of the download."""
        test, runs = self, []

        class Failing(Laptops):
            @contextlib.contextmanager
            def cluster(self, *args):
                with super().cluster(*args) as c:
                    runs.append(c)
                    if len(runs) <= failures:
                        def fail():
                            wait_until(lambda: any(t.done_chunks >= 3 for t in c.node.transfers()), 10, "the download runs")
                            test.nodes[-1].stop()
                        end = test.in_thread(fail)
                        yield c
                        test.assertIsNone(end())
                    else:
                        yield c

        computer, ends = self.laptops(sources, Failing)
        return computer, ends, runs

    def test_failed_run_is_repeated(self):
        """G13.7: a run in which a source failed doesn't count; the next one, with all sources, does."""
        for sources in (1, 2):              # with one, the download fails. With two, the other one finishes it
            with self.subTest(sources=sources):
                self.nodes.clear()
                computer, ends, runs = self.cluster_with_failure(sources, 1)
                with self.assertLogs("peersync", "WARNING"):
                    rows = laptops.run_until_complete(group(sources, 1 * MB), self.files(), self.work, computer)
                computer.finish()
                self.assertEqual([end() for end in ends], [None] * sources)
                self.assertEqual((len(runs), len(self.nodes)), (2, 2 * sources))
                self.assertEqual([(r["peer_failures"], r["num_sources"]) for r in rows], [(0, sources)])
                self.assertGreater(min(json.loads(rows[0]["chunks_per_peer"]).values()), 0)
                self.assert_clean()

    def test_gives_up(self):
        """G13.7: after three failures in a row it ends with an error, and not in an endless loop."""
        computer, ends, runs = self.cluster_with_failure(1, 99)
        with self.assertLogs("peersync", "WARNING"), self.assertRaisesRegex(BenchError, "3 times in a row"):
            laptops.run_until_complete(group(1, 1 * MB), self.files(), self.work, computer)
        self.assertEqual(len(runs), 3)
        computer.close()
        self.assertIsInstance(ends[0](), BenchError)
        self.assert_clean()

    def test_measuring_computer_is_gone(self):
        """G13.7: without the measuring computer, a source stops its node and ends with an error."""
        computer, (end,) = self.laptops(1)
        with self.assertRaises(ZeroDivisionError), computer.cluster([self.files()[2 * MB]], [None], SETTINGS, self.work):
            self.assertFalse(self.nodes[0].stopping.is_set())
            1 / 0
        computer.close()
        self.assertRegex(str(end()), "lost the connection")
        self.assert_clean()

    def test_wrong_command(self):
        """G13.7: a source refuses a wrong command, reports it and ends. A huge size must not fill its disk."""
        good = dict(name="s", port=1, limit=None, sizes=[2 * MB], settings={})
        for change, text in ((dict(sizes=[501 * MB]), "sizes"), (dict(sizes=[-1]), "sizes"), (dict(sizes=["9"]), "sizes"),
                             (dict(settings={"X": 1}), "X"), (dict(settings={"CHUNK_SIZE": 0}), "CHUNK_SIZE"), (dict(port=1), "")):
            with self.subTest(change):
                computer, (end,) = self.laptops(1)
                computer.links[0].send({**good, **change})
                with self.assertRaisesRegex(BenchError, f"has a problem: .*{text}"):
                    computer.links[0].answer(10)
                self.assertRegex(str(end()), "could not start")
                self.assert_clean()

    def test_nobody_measures(self):
        """G13.7: a source that is started first says what to do."""
        with self.assertRaisesRegex(BenchError, "Start `measure` there first"):
            run_source(HOST, free_port())


class TestConnections(LaptopTestCase):

    def test_waiting_for_laptops(self):
        """G13.7: other programs and laptops that left again don't count, and too few laptops end the waiting."""
        self.patch("HELLO_S", 0.3)
        computer = Laptops(HOST, 0)
        self.addCleanup(computer.close)
        end = self.in_thread(computer.wait_for, 2, 15)
        connect = lambda: socket.create_connection((HOST, computer.port), 5)
        with connect(), connect() as rude, connect() as wrong:      # the first one says nothing
            rude.sendall(b"GET / HTTP/1.1\r\n\r\n")
            wrong.sendall(b'{"hello": "something else"}\n')
            with connect() as sock:
                Link(sock, HOST).send(HELLO)
                wait_until(lambda: len(computer.links) == 1, 5, "the laptop is counted")
            wait_until(lambda: not computer.links, 5, "it left again")
            with connect() as a, connect() as b:
                Link(a, HOST).send(HELLO)
                Link(b, HOST).send(HELLO)
                self.assertIsNone(end())
                self.assertEqual(len(computer.links), 2)
                with self.assertRaises(OSError):
                    connect()               # a third laptop must not wait for nothing
        with contextlib.closing(Laptops(HOST, 0)) as other, self.assertRaisesRegex(BenchError, "only 0 of 1"):
            other.wait_for(1, 0.1)

    def test_commands(self):
        """G13.7: commands arrive whole, in any pieces; anything else is an error and never waits for ever."""
        ours, theirs = socket.socketpair()
        with ours, theirs:
            link = Link(ours, HOST)
            theirs.sendall(b'{"a": 1}\n{"b"')
            self.assertEqual(link.read(1), {"a": 1})
            with self.assertRaisesRegex(BenchError, "in time"):
                link.read(0.1)
            theirs.sendall(b": 2}\n")
            self.assertEqual(link.read(1), {"b": 2})
            for bad in (b"[1]\n", b"\xff\n", b"\n", b"[" * 60_000 + b"\n"):
                theirs.sendall(bad)
                with self.subTest(bad[:5]), self.assertRaisesRegex(BenchError, "something else"):
                    link.read(1)
            theirs.sendall(b"x" * (laptops.MAX_LINE + 5000))
            with self.assertRaisesRegex(BenchError, "something else"):
                link.read(2)
            self.assertFalse(link.is_closed())
            theirs.close()
            with self.assertRaisesRegex(BenchError, "lost"):
                Link(ours, HOST).read()


class TestCharts(LaptopTestCase):

    def row(self, experiment: str, setup: str, sources: int, duration: float) -> list:
        limited = experiment != "E1"
        limit = '{"a": 2000000, "b": 5000000}' if experiment == "E3" else 5000000 * limited
        mode = {"E1": UNLIMITED, "E2": LIMITED, "E3": "hetero"}[experiment]
        return [f"{experiment}-x-1", "t", setup, mode, 10 * MB, 65536, sources, limit, 1, duration, 0.1, 10 / duration,
                '{"a": 3, "b": 7}', 0, True]

    def test_setups_are_never_mixed(self):
        """G13.7: results of one PC and of several laptops get their own charts and means."""
        raw = self.tmp / "raw"
        raw.mkdir()
        (raw / "rtt.csv").write_text("run_id,timestamp,setup,condition,num_peers,seq,rtt_ms\nE5,t,single-pc,idle,3,1,1.0\n")
        single = [self.row("E1", "single-pc", 1, 1), self.row("E2", "single-pc", 1, 2), self.row("E3", "single-pc", 2, 3)]
        multi = [self.row("E1", "multi-pc", 1, 8), self.row("E1", "multi-pc", 2, 4), self.row("E2", "multi-pc", 1, 5)]
        seen = []
        real = plot.speedup_vs_peers

        def draw(rows):
            seen.append({r["setup"] for r in rows})
            figure = real(rows)
            seen.append([line.get_label() for line in figure.axes[0].get_lines()][1:])
            return figure

        draw.__name__ = real.__name__
        names = ["throughput_vs_peers", "throughput_vs_size", "speedup_vs_peers", "chunks_per_peer", "rtt_idle_vs_transfer"]
        text = {}
        with mock.patch.object(plot, "speedup_vs_peers", draw):
            for case, rows in (("single", single), ("both", single + multi)):
                with open(raw / "throughput.csv", "w", newline="", encoding="utf-8") as f:
                    csv.writer(f).writerows([THROUGHPUT_COLUMNS, *rows])
                output = io.StringIO()
                with contextlib.redirect_stdout(output):
                    paths = plot.make_charts(raw, self.tmp / case)
                text[case] = output.getvalue()
                self.assertEqual([p.stem for p in paths], names + [f"{n}_multi_pc" for n in names[:3]] * (case == "both"))
                self.assertTrue(all(p.read_bytes().startswith(b"\x89PNG") for p in paths))
        self.assertEqual(seen, [{"single-pc"}, ["Upload limit 5 MB/s per source", "No limit (all nodes on one PC)"]] * 2
                         + [{"multi-pc"}, ["Upload limit 5 MB/s per source (several laptops)", "No limit (several laptops)"]])
        self.assertTrue(text["both"].startswith(text["single"]), "the laptops changed the results of one PC")
        extra = text["both"][len(text["single"]):]
        self.assertIn("Several laptops", extra)
        self.assertRegex(extra, r"10 MB +2 +1 +4\.00 ± 0\.00 +2\.50 ± 0\.00 +2\.00 +100%")


if __name__ == "__main__":
    unittest.main()
