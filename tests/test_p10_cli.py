"""Gate G10: the terminal UI and main.py (DEVELOPMENT_PLAN.md §10 P10)."""

import contextlib
import io
import os
import queue
import random
import re
import subprocess
import sys
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock

from peersync import events
from peersync.downloader import TransferStatus
from peersync.events import Event
from peersync.file_store import RemoteFile
from peersync.node import PeerInfo
from peersync.ui.cli import (COMMANDS, Cli, Command, CommandError, EventFormatter, clean, find_file, find_peer,
                             format_size, format_transfer, parse_command)
from tests.helpers import SMALL, DownloadTestCase, free_port, local_cluster, make_random_file, sha256_file, wait_until

ROOT = Path(__file__).resolve().parent.parent
SEED = 10
A, B, C = "a" * 32, "b" * 32, "c" * 32


class Program:
    """main.py in its own process, used like a person would: type lines, read what appears."""

    def __init__(self, test, *args, encoding="utf-8"):
        env = {**os.environ, "PYTHONIOENCODING": encoding}
        self.process = subprocess.Popen([sys.executable, str(ROOT / "main.py"), *args], cwd=ROOT, env=env,
                                        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self.output, self.errors, self.encoding = [], [], encoding
        self.readers = [threading.Thread(target=self._read, args=pair, daemon=True)
                        for pair in ((self.process.stdout, self.output), (self.process.stderr, self.errors))]
        for reader in self.readers:
            reader.start()
        test.addCleanup(self.close)

    def _read(self, stream, lines):
        for line in stream:
            lines.append(line.decode(self.encoding).rstrip("\r\n"))

    def type(self, line: str | bytes):
        self.process.stdin.write(line if isinstance(line, bytes) else line.encode(self.encoding, "replace") + b"\n")
        self.process.stdin.flush()

    def expect(self, pattern: str, timeout=10) -> re.Match:
        """Wait for a line that matches the whole pattern."""
        try:
            return wait_until(lambda: next(filter(None, (re.fullmatch(pattern, s) for s in list(self.output))), None),
                              timeout, pattern)
        except TimeoutError as e:
            raise AssertionError(f"{e}\noutput: {self.output}\nerrors: {self.errors}") from None

    def wait(self, timeout=10) -> int:
        code = self.process.wait(timeout)
        for reader in self.readers:
            reader.join(5)
        return code

    def close(self):
        if self.process.poll() is None:
            self.process.kill()
        self.process.wait(10)
        for reader in self.readers:
            reader.join(5)
        for stream in (self.process.stdin, self.process.stdout, self.process.stderr):
            with contextlib.suppress(OSError):
                stream.close()


class TestParser(unittest.TestCase):

    def test_valid_commands(self):
        """G10.1: every command with valid arguments, extra spaces and quotes is understood exactly."""
        for line, expected in {
            "/peers": Command("/peers"), "  /files  ": Command("/files"), "/TRANSFERS\t": Command("/transfers"),
            "/quit\n": Command("/quit"), "/help": Command("/help"),
            "/all hi": Command("/all", text="hi"),
            "  /all   two  spaces  stay  ": Command("/all", text="two  spaces  stay"),
            '/all "quotes" stay': Command("/all", text='"quotes" stay'), "/all /quit": Command("/all", text="/quit"),
            "/msg Bob hi there": Command("/msg", "Bob", "hi there"),
            "/msg   Bob    hi": Command("/msg", "Bob", "hi"),
            '/msg "Ali Khan" hi "you"': Command("/msg", "Ali Khan", 'hi "you"'),
            '/msg "Ali Khan"hi': Command("/msg", "Ali Khan", "hi"),
            "/share C:\\my files\\a b.txt": Command("/share", text="C:\\my files\\a b.txt"),
            '/share "C:\\my files\\a.txt"': Command("/share", text="C:\\my files\\a.txt"),
            "/share it's": Command("/share", text="it's"), '/share "': Command("/share", text='"'),
            "/get ABC123": Command("/get", text="abc123"),
        }.items():
            with self.subTest(line):
                self.assertEqual(parse_command(line), expected)
        for empty in ("", "   ", "\t", "\n", "\u3000"):
            self.assertIsNone(parse_command(empty))

    def test_wrong_commands(self):
        """G10.1: missing or extra arguments, unknown commands and plain text give a helpful error."""
        for line, reason in {
            "/all": "usage: /all <text>", "/all   ": "usage: /all <text>", "/share": "usage: /share <path>",
            "/get": "usage: /get <file id>", "/msg": "usage: /msg <name|id> <text>", "/msg Bob": "usage: /msg",
            "/msg Bob   ": "usage: /msg", '/msg "Ali Khan"': "usage: /msg", '/msg "Ali Khan hi': "usage: /msg",
            '/msg "" hi': "usage: /msg", '/msg " " hi': "usage: /msg",
            "/peers now": "usage: /peers$", "/quit now": "usage: /quit$", "/help me": "usage: /help$",
            "/foo": "unknown command /foo. Type /help", "/": "unknown command /.", "//peers": "unknown command",
            "/peersx": "unknown command", "hello": "commands start with /.*type /all <text>",
        }.items():
            with self.subTest(line), self.assertRaisesRegex(CommandError, reason.replace("|", "\\|")):
                parse_command(line)

    def test_help_lists_everything(self):
        """G10.1: /help shows exactly the commands of plan §10."""
        self.assertEqual(sorted(COMMANDS), sorted(["/peers", "/all", "/msg", "/share", "/files", "/get", "/transfers",
                                                   "/quit", "/help"]))


class TestLookup(unittest.TestCase):

    def test_find_peer(self):
        """G10.2: a peer is found by name or ID; two that fit give an error that lists both."""
        def peer(node_id, name):
            return PeerInfo(node_id, name, "127.0.0.1", 5000)

        ann, bob, bob2, short = peer(A, "Ann"), peer(B, "Bob"), peer(C, "Bob"), peer("ab" + "0" * 30, "b")
        peers = [ann, bob, bob2, short]
        self.assertIs(find_peer("Ann", peers), ann)
        self.assertIs(find_peer("aa", peers), ann)
        self.assertIs(find_peer(B.upper(), peers), bob)
        self.assertIs(find_peer("cccccccc", peers), bob2)
        self.assertIs(find_peer("b", peers), short, "a name wins over the start of an ID")
        for target, found in (("Bob", (B, C)), ("a", (A, short.node_id))):
            with self.assertRaises(CommandError) as caught:
                find_peer(target, peers)
            self.assertEqual({line.split()[0] for line in caught.exception.lines[1:]}, set(found))
            self.assertIn("use the ID", str(caught.exception))
        for target in ("Eve", "bob", "d", A + "a"):
            with self.subTest(target), self.assertRaisesRegex(CommandError, "no peer called .*/peers"):
                find_peer(target, peers)

    def test_name_that_looks_like_an_id(self):
        """G10.2: a peer that calls itself like another one's ID never gets that one's messages."""
        ann, thief = PeerInfo(A, "Ann", "127.0.0.1", 1), PeerInfo(B, A, "127.0.0.1", 2)
        self.assertIs(find_peer(A, [thief, ann]), ann)
        thief.name = A[:8]                          # the short form that /peers shows
        with self.assertRaisesRegex(CommandError, "could be any"):
            find_peer(A[:8], [thief, ann])

    def test_find_file(self):
        """G10.2: a file ID prefix must fit exactly one file; otherwise both are listed, or a clear error."""
        files = [RemoteFile("ab" + "1" * 62, "one", 1, {A}), RemoteFile("ab" + "2" * 62, "two\n* fake", 1, {A})]
        self.assertIs(find_file("ab1", files), files[0])
        self.assertIs(find_file(files[1].file_id, files), files[1])
        with self.assertRaises(CommandError) as caught:
            find_file("ab", files)
        self.assertEqual(caught.exception.lines[1:], tuple(f"  {f.file_id}  {f.name}" for f in files))
        with self.assertRaisesRegex(CommandError, "no file .*/files"):
            find_file("c", files)


class TestOutput(unittest.TestCase):

    def test_clean(self):
        """G10.3: control characters from other computers are shown as codes; normal text stays."""
        for text, expected in (("a\nb", "a\\nb"), ("\x1b[2J", "\\x1b[2J"), ("\r[Bob] hi", "\\r[Bob] hi"),
                               ("a\u202eb", "a\\u202eb"), ("\x9b1m", "\\x9b1m"), ("\udc80", "\\udc80"),
                               ("\u2028", "\\u2028")):
            self.assertEqual(clean(text), expected)
        for text in ("plain", "سلام", "日本", "é ñ", "👨\u200d👩\u200d👧", "a\u00a0b", "C:\\new"):
            self.assertEqual(clean(text), text)

    def test_events(self):
        """G10.4: every kind of event is shown with names instead of IDs, and with the important facts."""
        f = EventFormatter()
        steps = [
            (events.PEER_JOINED, dict(node_id=A, name="Ann", host="1.2.3.4", port=5000),
             ["* Ann joined (aaaaaaaa, 1.2.3.4:5000)"]),
            (events.PEER_STATUS, dict(node_id=A, reachable=False, last_seen=0), ["* Ann does not answer"]),
            (events.PEER_STATUS, dict(node_id=A, reachable=True, last_seen=0), ["* Ann answers again"]),
            (events.MESSAGE, dict(msg_id="1", from_id=A, from_name="Ann", text="hi", private=False), ["[Ann] hi"]),
            (events.MESSAGE, dict(msg_id="2", from_id=A, from_name="Ann", text="hi", private=True), ["[Ann, private] hi"]),
            (events.MESSAGE_ACKED, dict(msg_id="3", peer_id=A, rtt_ms=1.26), ["  (delivered to Ann, 1.3 ms)"]),
            (events.FILE_AVAILABLE, dict(file_id="12345678ab", name="f", size=1536, holders=[A]),
             ["* new file: f (1.5 KB). Type /get 12345678"]),
            (events.FILE_AVAILABLE, dict(file_id="12345678ab", name="f", size=1536, holders=[A, B]), []),
            (events.TRANSFER_STARTED, dict(transfer_id="t", file_id="x", name="f", size=0, sources=[A, B]),
             ["* downloading f (0 B) from Ann, bbbbbbbb"]),
            (events.TRANSFER_PEER_FAILED, dict(transfer_id="t", node_id=A, reason="timed out"),
             ["* stopped using Ann: timed out"]),
            (events.TRANSFER_WAITING, dict(transfer_id="t", timeout_s=120.0),
             ["* f: waiting for the others to come back, up to 120 seconds"]),
            (events.TRANSFER_PROGRESS, dict(transfer_id="t", done_chunks=9, total_chunks=100), []),
            (events.TRANSFER_PROGRESS, dict(transfer_id="t", done_chunks=10, total_chunks=100), ["  f: 10%"]),
            (events.TRANSFER_PROGRESS, dict(transfer_id="t", done_chunks=19, total_chunks=100), []),
            (events.TRANSFER_PROGRESS, dict(transfer_id="t", done_chunks=100, total_chunks=100), []),
            (events.TRANSFER_DONE, dict(transfer_id="t", path="P", duration_s=2, throughput_MBps=5.04, verify_s=1,
                                        verified=True, per_peer={B: 40, A: 60}, failures={}),
             ["* downloaded and checked: P", "  2.00 s, 5.0 MB/s, chunks: Ann 60, bbbbbbbb 40"]),
            (events.TRANSFER_FAILED, dict(transfer_id="u", reason="no sources"),
             ["* could not download the file: no sources"]),
            (events.PEER_LEFT, dict(node_id=A, name="Ann", reason="bye"), ["* Ann left (bye)"]),
            (events.LOG, dict(level="WARNING", text="x"), ["* WARNING: x"]),
        ]
        self.assertEqual({kind for kind, _, _ in steps}, set(events.ALL_KINDS))
        for kind, data, expected in steps:
            self.assertEqual(f.lines(Event(kind, data)), expected)

    def test_numbers(self):
        """G10.4: sizes and transfer lines are easy to read."""
        self.assertEqual([format_size(n) for n in (0, 999, 1000, 1_500_000, 2_500_000_000, 5e13)],
                         ["0 B", "999 B", "1.0 KB", "1.5 MB", "2.5 GB", "50000.0 GB"])
        status = TransferStatus("t", "f" * 64, "", 0)
        self.assertEqual(format_transfer(status), "  running   0%        0 B  ffffffff")
        status = TransferStatus("t", "f" * 64, "a.txt", 2000, "running", 1, 3)
        self.assertEqual(format_transfer(status), "  running  33%     2.0 KB  a.txt")
        status = TransferStatus("t", "f" * 64, "empty", 0, "done", 0, 0)
        self.assertEqual(format_transfer(status), "  done    100%        0 B  empty")


class TestCli(DownloadTestCase):

    def ui(self, *names):
        """A Cli on the first node of a small cluster, and a list that receives everything it prints."""
        nodes = self.cluster(3)
        output = io.StringIO()
        redirect = contextlib.redirect_stdout(output)
        redirect.__enter__()
        self.addCleanup(redirect.__exit__, None, None, None)
        return Cli(nodes[0]), nodes, output

    def test_fuzzing(self):
        """G10.3: 2,000 random lines never crash the UI, and nothing it prints contains a control character."""
        cli, nodes, output = self.ui()
        rng = random.Random(SEED)
        words = [*COMMANDS, "node1", "node2", nodes[1].node_id, '"', "'", " ", "\\", "CON", "NUL", "C:", "..", "~"]
        words.remove("/quit")
        alphabet = [*map(chr, range(256)), "\u202e", "\ud800", "\u2028", "😀", "\u0660"]
        with mock.patch("peersync.ui.cli.log.exception") as crashed:
            for i in range(2000):
                size = 100_000 if i % 100 == 0 else rng.randrange(40)
                parts = [rng.choice(words) + rng.choice(("", " ")) for _ in range(rng.randrange(4))]
                line = "".join(parts) + "".join(rng.choices(alphabet, k=size))
                self.assertTrue(cli.execute(line), f"line {i}, seed {SEED}: {line[:80]!r}")
            self.assertEqual(crashed.call_args_list, [], f"seed {SEED}")
        printed = output.getvalue()
        self.assertNotIn("went wrong", printed)
        bad = {c for line in printed.split("\n") for c in line if clean(c) != c}
        self.assertEqual(bad, set())
        self.assertGreater(printed.count("error:"), 1000)

    def test_unexpected_error(self):
        """G10.3: even a bug in the node only prints an error, and the UI goes on."""
        cli, nodes, output = self.ui()
        with mock.patch.object(nodes[0], "peers", side_effect=RuntimeError("boom")), \
                mock.patch("peersync.ui.cli.log.exception") as logged:
            self.assertTrue(cli.execute("/peers"))
        self.assertIn("something went wrong", output.getvalue())
        logged.assert_called_once()
        with mock.patch("builtins.print", side_effect=BrokenPipeError), self.assertLogs("peersync.ui.cli", "WARNING"):
            self.assertTrue(cli.execute("/help"))

    def test_strange_event(self):
        """G10.3: an event the UI can't print doesn't end the thread that prints."""
        cli, nodes, output = self.ui()
        node = mock.Mock(events=queue.Queue())
        for event in (Event(events.PEER_LEFT, {}), Event(events.LOG, dict(level="I", text="next")), None):
            node.events.put(event)
        with self.assertLogs("peersync.ui.cli", "ERROR"):
            Cli(node)._print_events()
        self.assertEqual(output.getvalue(), "* I: next\n")

    def test_ways_to_quit(self):
        """G10.6: /quit, the end of the input and Ctrl+C all stop the node and its threads."""
        for i, last in enumerate(("/quit", EOFError, KeyboardInterrupt)):
            with self.subTest(last), local_cluster(2, self.tmp / str(i), settings=SMALL) as nodes, \
                    contextlib.redirect_stdout(io.StringIO()) as output:
                with mock.patch("builtins.input", side_effect=["/peers", last]):
                    Cli(nodes[0]).run()
                self.assertTrue(nodes[0].stopping.is_set())
                self.assertEqual([t.name for t in threading.enumerate() if t.name == "cli-events"], [])
                self.assertIn("* node1 joined", output.getvalue())


class TestProgram(unittest.TestCase):

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)

    def start(self, name, *args, encoding="utf-8") -> tuple[Program, int]:
        program = Program(self, "--name", name, "--port", "0", "--host", "127.0.0.1", "--dir", str(self.tmp / name),
                          *args, encoding=encoding)
        return program, int(program.expect(rf"PeerSync: {name} .*port (\d+)\. .*")[1])

    def assertClean(self, *programs):
        for p in programs:
            self.assertEqual((p.wait(), p.errors), (0, []))

    def test_session(self):
        """G10.4: 3 real processes join, chat, share and download; the file is identical."""
        a, port = self.start("A")
        b, _ = self.start("B", "--connect", f"127.0.0.1:{port}")
        c, _ = self.start("C", "--connect", f"127.0.0.1:{port}")
        programs = {"A": a, "B": b, "C": c}
        for name, program in programs.items():
            for other in programs.keys() - {name}:
                program.expect(rf"\* {other} joined \(.*\)")
        a.type("/all hello سلام 😀")
        for program in (b, c):
            program.expect(r"\[A\] hello سلام 😀")
        for other in "BC":
            a.expect(rf"  \(delivered to {other}, \d+\.\d ms\)")
        b.type("/msg C just for you")
        c.expect(r"\[B, private\] just for you")

        path = make_random_file(self.tmp / "my file.bin", 5_000_000, seed=SEED)
        a.type(f'/share "{path}"')
        file_id = a.expect(r"sharing .*my file\.bin \(ID (\w{8})\)")[1]
        b.type(f"/share {path}")
        b.expect(rf"sharing .* \(ID {file_id}\)")
        c.expect(rf"\* new file: my file\.bin \(5\.0 MB\)\. Type /get {file_id}")
        wait_until(lambda: (c.type("/files"), any("(from 2)" in s for s in list(c.output)))[1], 10, "2 holders")
        c.type(f"/get {file_id[:4]}")
        c.expect(r"\* downloading my file\.bin \(5\.0 MB\) from [AB], [AB]")
        saved = Path(c.expect(r"\* downloaded and checked: (.*)", 20)[1])
        self.assertEqual(saved, (self.tmp / "C" / "downloads" / "my file.bin"))
        self.assertEqual(sha256_file(saved), sha256_file(path))
        c.type("/transfers")
        c.expect(r"  done    100%     5\.0 MB  my file\.bin")
        self.assertFalse(any("just for you" in line for line in a.output), "a private message reached A")
        for program in programs.values():
            program.type("/quit")
        self.assertClean(*programs.values())
        for name in programs:                       # the details go to the log, not to the screen
            self.assertRegex((self.tmp / name / "node.log").read_text("utf-8"), r" INFO .* connection to \w+ ended")

    def test_upload_limit(self):
        """G10.4: --upload-limit really limits the node: 2 MB at 1 MB/s take about 2 s."""
        a, port = self.start("A", "--upload-limit", "1MB")
        b, _ = self.start("B", "--connect", f"127.0.0.1:{port}")
        a.type(f"/share {make_random_file(self.tmp / 'f', 2_000_000, seed=SEED)}")
        b.type("/get " + b.expect(r"\* new file: f .*/get (\w+)")[1])
        self.assertAlmostEqual(float(b.expect(r"  (\d+\.\d+) s, .* MB/s, chunks: A 2")[1]), 1.9, delta=0.3)

    def test_random_bytes(self):
        """G10.3: 2,000 lines of random bytes typed into the real program: no traceback, and it still quits."""
        rng = random.Random(SEED)
        lines = [rng.choice((b"", b"/all ", b"/msg ", b"/get ", b"/share ")) + rng.randbytes(rng.randrange(60))
                 for _ in range(2000)]
        program, _ = self.start("A")
        program.type(b"\n".join(line.replace(b"/quit", b"").replace(b"\x1a", b"") for line in lines) + b"\n/quit\n")
        self.assertClean(program)
        self.assertNotIn("Traceback", (self.tmp / "A" / "node.log").read_text("utf-8"))
        self.assertGreater(sum(line.startswith("error:") for line in program.output), 1000)

    def test_simple_terminal(self):
        """G10.3: a terminal that can only show ASCII gets ? for other characters, and works on."""
        a, port = self.start("A", encoding="ascii")
        b, _ = self.start("B", "--connect", f"127.0.0.1:{port}")
        a.expect(r"\* B joined .*")
        b.type("/all 😀 one")
        b.type("/all two")
        a.expect(r"\[B\] \? one")
        a.expect(r"\[B\] two")

    def test_startup_errors(self):
        """G10.5: each startup problem gives a clear message on stderr, a non-zero exit code and no traceback."""
        _, port = self.start("A")
        (self.tmp / "file").write_text("x")
        (self.tmp / "logdir" / "node.log").mkdir(parents=True)
        (self.tmp / "nofolder").mkdir()
        (self.tmp / "nofolder" / "shared").write_text("x")
        name, folder = ("--name", "X"), ("--dir", str(self.tmp / "x"))
        ok = (*name, *folder, "--host", "127.0.0.1", "--port", "0")
        cases = {
            "port in use": ((*ok, "--port", str(port)), rf"can't listen on 127\.0\.0\.1:{port}\. Is another"),
            "wrong host": ((*ok, "--host", "192.0.2.1"), r"can't listen on 192\.0\.2\.1"),
            "nobody there": ((*ok, "--connect", f"127.0.0.1:{free_port()}"), "can't connect to 127.0.0.1:.* running"),
            "unknown host": ((*ok, "--connect", "no.such.host.invalid:5000"), "can't connect to no.such.host"),
            "no port": ((*ok, "--connect", "127.0.0.1"), "'127.0.0.1' is not an address like"),
            "no host": ((*ok, "--connect", ":5000"), "is not an address like"),
            "port too big": ((*ok, "--connect", "127.0.0.1:65536"), "not a port number"),
            "port text": ((*name, *folder, "--port", "abc"), "'abc' is not a port number"),
            "port negative": ((*name, *folder, "--port=-1"), "'-1' is not a port number"),
            "port long": ((*name, *folder, "--port", "0000009999999"), "not a port number"),
            "folder is a file": ((*ok, "--dir", str(self.tmp / "file")), "can't use the folder"),
            "folder in a file": ((*ok, "--dir", str(self.tmp / "file" / "sub")), "can't use the folder"),
            "no log possible": ((*ok, "--dir", str(self.tmp / "logdir")), "can't use the folder"),
            "shared is a file": ((*ok, "--dir", str(self.tmp / "nofolder")), "can't use the folder"),
            "no name": ((*folder,), "required: --name"), "no folder": ((*name,), "required: --dir"),
            "empty name": (("--name", " ", *folder), "visible character"),
            "long name": (("--name", "x" * 256, *folder), "at most 255 characters"),
            "bad limit": ((*ok, "--upload-limit", "5XB"), "invalid rate '5XB'"),
            "bad ui": ((*ok, "--ui", "web"), "invalid choice"), "unknown": ((*ok, "--foo"), "unrecognized"),
        }

        def run(case):
            # Each its own folder: they run at the same time, and a folder can have only one node.
            number, args = case
            args = [f"{arg}{number}" if arg == folder[1] else arg for arg in args]
            env = {**os.environ, "PYTHONIOENCODING": "utf-8"}
            return subprocess.run([sys.executable, str(ROOT / "main.py"), *args], cwd=ROOT, env=env, timeout=30,
                                  stdin=subprocess.DEVNULL, capture_output=True, encoding="utf-8")

        with ThreadPoolExecutor(5) as pool:
            for (what, (_, reason)), done in zip(cases.items(), pool.map(run, enumerate(args for args, _ in cases.values()))):
                with self.subTest(what):
                    self.assertIn(done.returncode, (1, 2), done.stderr)
                    self.assertRegex(done.stderr, f"error: .*{reason}")
                    self.assertNotIn("Traceback", done.stderr + done.stdout)
                    self.assertEqual(done.stdout, "")

    def test_quit(self):
        """G10.6: /quit ends the program within 2 s with code 0, and the other nodes see it say goodbye."""
        a, port = self.start("A")
        others = [self.start(name, "--connect", f"127.0.0.1:{port}")[0] for name in "BC"]
        for other in others:
            other.expect(r"\* A joined .*")
        t0 = time.monotonic()
        a.type("/quit")
        self.assertEqual(a.wait(), 0)
        self.assertLess(time.monotonic() - t0, 2)
        for other in others:
            other.expect(r"\* A left \(bye\)", 2)
            self.assertIsNone(other.process.poll())
            other.process.stdin.close()             # the end of the input works like /quit
        self.assertClean(a, *others)


if __name__ == "__main__":
    unittest.main()
