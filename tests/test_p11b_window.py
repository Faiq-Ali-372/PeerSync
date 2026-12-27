"""Gate G11, the new window: profile, start pages, load, and what can be read (DEVELOPMENT_PLAN.md §10 P11b).

As in test_p11_gui.py, the windows are real but fully transparent, and nothing here touches the real
profile of the user: every test has its own folder.
"""

import contextlib
import dataclasses
import gc
import io
import json
import os
import random
import socket
import subprocess
import sys
import threading
import time
import tkinter as tk
import tkinter.font
import unittest
from pathlib import Path
from unittest import mock

import _tkinter
import main
from peersync.app import build_node
from peersync.events import Event
from peersync.test_hooks import TestHooks
from peersync.ui import gui as gui_module
from peersync.ui import profile as profiles
from peersync.ui import start as start_module
from peersync.ui import widgets
from peersync.ui.gui import Gui
from peersync.ui.profile import MAX_NAME_CHARS, Profile, ProfileError
from peersync.ui.start import JoinForm, StartWindow
from tests.helpers import SMALL, DownloadTestCase, free_port, make_random_file, sha256_file, wait_until
from tests.test_p11_gui import (ROOT, FakeNode, ThreadNotes, WindowTestCase, file_event, joined, message, progress, shared,
                                started, waiting)

SLOW_HELLO = dataclasses.replace(SMALL, HANDSHAKE_TIMEOUT_S=20)
FILE = "profile.json"


class StartTestCase(WindowTestCase):

    def setUp(self):
        super().setUp()
        self.home = self.tmp / "home"

    def root(self) -> tk.Tk:
        try:
            root = gui_module.open_window()
        except OSError as e:
            self.skipTest(f"no display: {e}")
        root.attributes("-alpha", 0.0)
        return root

    def make_node(self, profile, port, settings=SMALL):
        """As main.py does, but always on a free port of this computer, unless the test asks for a port."""
        folder = Path(profile.folder)
        folder.mkdir(parents=True, exist_ok=True)
        node = build_node(profile.name, 0 if port == Profile.port else port, str(folder), host="127.0.0.1",
                          settings=settings)
        self.addCleanup(node.stop)
        node.start()
        return node

    def start(self, settings=SMALL) -> StartWindow:
        start = StartWindow(self.root(), lambda profile, port: self.make_node(profile, port, settings), self.home)
        self.problems = []
        real = start._callback_failed

        def callback_failed(kind, error, traceback):
            self.problems.append(error)
            real(kind, error, traceback)

        start.root.report_callback_exception = callback_failed
        start.root.after(15_000, start.close)       # run() must end, also if something is broken

        def close():
            with contextlib.suppress(tk.TclError):
                start.close()
            if start.node is not None:
                start.node.stop()
            if start._thread is not None:
                start._thread.join(5)
            for name in list(vars(start)):
                delattr(start, name)
            gc.collect()                    # Tk must be freed by the main thread

        self.addCleanup(close)
        return start

    def press(self, start, text) -> None:
        """Click the button with this text, as it is on the screen."""
        found = [w for w in everything(start.root) if isinstance(w, tk.Button) and w["text"] == text]
        self.assertEqual(len(found), 1, f"{text!r}: the page says {self.words(start)}")
        found[0].invoke()

    def words(self, start) -> list[str]:
        start.root.update()
        return [w["text"] for w in everything(start.root) if isinstance(w, (tk.Label, tk.Button)) and w["text"]]

    def run_main(self, args, driver) -> tuple[int, str]:
        """main() with a window that nobody sees. `driver(root)` runs again and again until it returns True."""
        self.addCleanup(gc.collect)             # Tk must be freed by the main thread, not by a thread of the next test
        errors, failures, root = io.StringIO(), [], self.root()
        errors.reconfigure = lambda **options: None

        def drive():
            try:
                if driver(root):
                    return
            except Exception as e:              # end the program, or the test would wait forever
                failures.append(e)
                root.destroy()
                return
            root.after(20, drive)

        root.after(20, drive)
        end = root.after(20_000, root.destroy)
        with contextlib.ExitStack() as stack:
            for patch in (mock.patch.object(gui_module, "open_window", lambda: root), mock.patch("main.logging.basicConfig"),
                          mock.patch("main.default_folder", lambda: self.home), mock.patch.object(sys, "stdin", None),
                          contextlib.redirect_stderr(errors)):
                stack.enter_context(patch)
            code = main.main([*args, "--host", "127.0.0.1", "--ui", "gui"])
        del end
        self.assertEqual(failures, [])
        return code, errors.getvalue()

    def silent_server(self) -> int:
        """Accepts connections, but never says anything. Returns its port."""
        server = socket.create_server(("127.0.0.1", 0))
        self.addCleanup(server.close)
        return server.getsockname()[1]


def everything(widget) -> list[tk.Misc]:
    """This widget and all inside it."""
    return [widget, *(w for child in widget.winfo_children() for w in everything(child))]


class TestProfile(StartTestCase):

    GOOD = Profile("Omar", "D:/PeerSync", 50501, 5e6, "192.168.1.5:50500", "dark")

    def write(self, data: bytes) -> None:
        self.home.mkdir(exist_ok=True)
        (self.home / FILE).write_bytes(data)

    def test_round_trip(self):
        """G11.11: what is saved is read again; no file means no profile; unknown fields don't matter."""
        self.assertIsNone(profiles.load(self.home))
        for profile in (self.GOOD, Profile("Zoë 李", str(self.tmp))):
            profiles.save(profile, self.home)
            self.assertEqual(profiles.load(self.home), profile)
        values = dataclasses.asdict(self.GOOD) | {"photo": "x.png", "version": 9}
        self.write(b"\xef\xbb\xbf" + json.dumps(values).encode())       # as Notepad saves it
        self.assertEqual(profiles.load(self.home), self.GOOD)

    def test_damaged_files(self):
        """G11.11: every beginning of the file, 2,000 random damages and wrong values give a clear message."""
        profiles.save(self.GOOD, self.home)
        whole, rng = (self.home / FILE).read_bytes(), random.Random(1111)
        damaged = [whole[:n] for n in range(len(whole.rstrip()))]
        for _ in range(2000):
            data = bytearray(whole)
            for _ in range(rng.randint(1, 8)):
                data[rng.randrange(len(data))] = rng.randrange(256)
            damaged.append(bytes(data))
        used = 0
        for data in damaged:
            self.write(data)
            with self.subTest(data=data):
                try:
                    self.assertIsInstance(profiles.load(self.home), Profile)        # some damages do no harm
                    used += 1
                except ProfileError as e:
                    self.assertRegex(str(e), "^your profile can't be used: ")
                    self.assertTrue(str(e).isprintable(), "seed 1111")
        self.assertLess(used, 1000, "seed 1111: nearly all damages must be noticed")

    def test_wrong_values(self):
        """G11.11: a value that the program couldn't use is noticed when the profile is read, not later."""
        good = dataclasses.asdict(self.GOOD)
        bad = [("name", v) for v in ("", "  ", "x" * (MAX_NAME_CHARS + 1), "a\nb", "\ud800", 7, None, ["x"])]
        bad += [("folder", v) for v in ("", " ", "a\0b", 5, None)]
        bad += [("port", v) for v in (-1, 65536, "50500", 1.5, True, None, 10**400)]
        bad += [("upload_limit", v) for v in (0, -1, "5MB", True, float("nan"), float("inf"), 10**400, [])]
        bad += [("last_address", v) for v in ("", "x", "x:", "x:0", "x:99999", "a\nb:5", 5)]
        bad += [("colours", v) for v in ("pink", "", 1, None)]
        for field, value in bad:
            with self.subTest(field=field, value=str(value)[:30]):
                self.write(json.dumps(good | {field: value}).encode())
                with self.assertRaisesRegex(ProfileError, "^your profile can't be used: .") as caught:
                    profiles.load(self.home)
                self.assertTrue(str(caught.exception).isprintable())
        for data in (b"", b"[]", b"5", b"null", b"{}", b'{"name": "x"}', b"[" * 50_000, b" " * 200_000, b"\xff\xfe", b"1" * 9000):
            with self.subTest(data=data[:20]):
                self.write(data)
                with self.assertRaises(ProfileError):
                    profiles.load(self.home)

    def test_failed_save(self):
        """G11.11: if saving fails at any step, the old profile is still complete and nothing is left behind."""
        profiles.save(self.GOOD, self.home)
        new = dataclasses.replace(self.GOOD, name="New")

        def half(values, file, **options):
            file.write('{"name": "N')
            raise OSError(28, "No space left on device")

        for place in (mock.patch.object(profiles.json, "dump", half),
                      mock.patch.object(profiles.os, "fsync", side_effect=OSError(5, "I/O error")),
                      mock.patch.object(profiles.os, "replace", side_effect=PermissionError(13, "in use"))):
            with place, self.assertRaises(OSError):
                profiles.save(new, self.home)
            self.assertEqual(profiles.load(self.home), self.GOOD)
            self.assertEqual([p.name for p in self.home.iterdir()], [FILE])

    def test_problems_are_shown(self):
        """G11.11: a broken profile, bad input and a folder that can't be written: a message on the page each time."""
        self.write(b'{"name": "Om')
        with self.assertLogs("peersync.ui.start", "WARNING"):
            start = self.start()
        self.assertIn("Create your profile", self.words(start))
        self.assertIn("Your profile can't be used: the file is damaged. Please create it again.", self.words(start))
        for name, text in (("  ", "Type a name, so the others know who you are."),
                           ("x" * (MAX_NAME_CHARS + 1), f"The name may have at most {MAX_NAME_CHARS} characters"),
                           ("a\tb", "The name must have at least one visible character and no control characters")):
            start.form.name.entry.delete(0, "end")
            start.form.name.entry.insert(0, name)
            self.press(start, "Create profile")
            self.assertIn(text, self.words(start))
        self.assertEqual((self.home / FILE).read_bytes(), b'{"name": "Om', "only a good profile replaces it")
        start.form.name.entry.delete(0, "end")
        start.form.name.entry.insert(0, "Omar")
        blocked = self.tmp / "a file"
        blocked.write_text("x")
        start.home = blocked                    # no folder can be created here
        self.press(start, "Create profile")
        self.assertRegex(" ".join(self.words(start)), "The profile can't be saved in .*a file")
        start.home, start.form.path = self.home, str(blocked)       # now the profile can be saved, but the node can't start
        with self.assertLogs("peersync.ui.start", "WARNING"):
            self.press(start, "Create profile")
        self.assertRegex(" ".join(self.words(start)), "PeerSync can't use the folder .*a file")
        start.form.path = str(self.tmp / "good")
        self.press(start, "Create profile")
        self.assertIn("Join the others", self.words(start))
        self.assertEqual(profiles.load(self.home), Profile("Omar", str(self.tmp / "good")))
        self.assertEqual(self.problems, [])

    def test_settings(self):
        """G11.11: the settings page checks every field, saves a good profile, and says if that fails."""
        gui = self.window(FakeNode())
        gui.profile, gui.home = self.GOOD, self.home
        gui.show_page("settings")
        form = gui.form

        def change(**fields):
            for name, text in fields.items():
                entry = getattr(form, name).entry
                entry.delete(0, "end")
                entry.insert(0, text)
            form.save()
            gui.root.update()
            return form.error["text"]

        self.assertEqual((form.name.get(), form.port.get(), form.limit.get()), ("Omar", "50501", "5MB"))
        for field, value in (("name", ""), ("port", "x"), ("port", "70000"), ("limit", "fast"), ("limit", "0"), ("limit", "nan")):
            before = getattr(form, field).get()
            self.assertGreater(len(change(**{field: value})), 10, (field, value))
            self.assertIsNone(profiles.load(self.home), "nothing is saved")
            change_back = getattr(form, field).entry
            change_back.delete(0, "end")
            change_back.insert(0, before)
        with mock.patch.object(profiles.os, "replace", side_effect=PermissionError(13, "in use")):
            self.assertIn("could not be saved", change(name="Ali"))
        self.assertEqual(change(name=" Ali ", port="0", limit="500KB"), "")
        expected = dataclasses.replace(self.GOOD, name="Ali", port=0, upload_limit=500_000)
        self.assertEqual((profiles.load(self.home), gui.profile), (expected, expected))
        self.assertEqual(change(limit=""), "")
        self.assertIsNone(profiles.load(self.home).upload_limit)
        gui.set_colours("light")
        self.assertEqual((profiles.load(self.home).colours, gui.root["background"]), ("light", gui.look.c.background))
        self.assertEqual(self.problems, [])


class TestStartPages(StartTestCase):

    def test_create_and_join(self):
        """G11.12: create a profile, join a real node, and the next start remembers both."""
        a = self.node("a")
        start = self.start()
        start.form.name.entry.insert(0, " Omar ")
        start.form.path = str(self.tmp / "omar")
        self.press(start, "Create profile")
        self.assertEqual(profiles.load(self.home), Profile("Omar", str(self.tmp / "omar")))
        self.press(start, "Connect")            # nothing typed in yet
        self.assertIn("An address looks like 192.168.1.5:50500", self.words(start))
        start.form.address.entry.insert(0, f" 127.0.0.1:{a.port} ")
        self.press(start, "Connect")
        node = start.run()
        self.assertIs(node, start.node)
        self.assertEqual([p.name for p in a.peers()], ["Omar"])
        self.assertEqual(profiles.load(self.home).last_address, f"127.0.0.1:{a.port}")
        self.assertEqual(start.root.winfo_children(), [], "the window is empty for what comes next")
        node.stop()

        again = self.start()
        self.assertIn("Welcome back, Omar", self.words(again))
        self.assertIn(f"Last time you joined through 127.0.0.1:{a.port}.", self.words(again))
        self.press(again, "Join again")
        self.assertIsNotNone(again.run())
        wait_until(lambda: [p.name for p in a.peers()] == ["Omar"], 2, "joined again")
        self.assertEqual(self.problems, [])

    def test_no_answer(self):
        """G11.12: while an address doesn't answer, the window goes on working. Then it says why, and the next try works."""
        a = self.node("a")
        profiles.save(Profile("Omar", str(self.tmp / "o"), last_address=f"127.0.0.1:{self.silent_server()}"), self.home)
        start = self.start()
        t0 = time.monotonic()
        self.press(start, "Join again")
        start.root.update()
        self.assertLess(time.monotonic() - t0, SMALL.HANDSHAKE_TIMEOUT_S / 2, "waited for the answer")
        self.assertEqual((start.form.button["text"], str(start.form.button["state"])), ("Connecting…", "disabled"))
        slowest, last = 0.0, time.monotonic()
        while start.form.button["text"] == "Connecting…":
            start.root.update()
            slowest, last = max(slowest, time.monotonic() - last), time.monotonic()
            self.assertLess(last - t0, 5, "no message")
            time.sleep(0.001)
        self.assertLess(slowest, 0.25, "the window froze")
        self.assertGreater(time.monotonic() - t0, 0.8, "it didn't wait at all")
        self.assertRegex(start.form.error["text"], r"^(No answer from|Could not connect to) 127\.0\.0\.1:\d+")
        nobody = socket.create_server(("127.0.0.1", 0))
        port = nobody.getsockname()[1]
        nobody.close()
        for address, expected in ((f"127.0.0.1:{port}", f"isn't running there on port {port}"),
                                  ("no.such.name.invalid", "There is no computer with the address"),
                                  ("x" * 70 + ".y:5", "There is no computer with the address"), ("1.2.3.4:x", "An address looks like")):
            start.form.address.entry.delete(0, "end")
            start.form.address.entry.insert(0, address)
            start.form.go()
            self.pump_start(start, lambda: start.form.button["text"] == "Connect", 15, address)
            self.assertIn(expected, start.form.error["text"], address[:30])
        start.form.address.entry.delete(0, "end")
        start.form.address.entry.insert(0, f"127.0.0.1:{a.port}")
        start.form.go()
        self.assertIsNotNone(start.run())
        self.assertEqual([p.name for p in a.peers()], ["Omar"])
        self.assertEqual(self.problems, [])

    def pump_start(self, start, cond, timeout, what):
        def step():
            start.root.update()
            return cond()
        return wait_until(step, timeout, what)

    def test_only_main_thread_uses_tk(self):
        """G11.4: on the start pages and while connecting, every single Tk call comes from the main thread."""
        a, calls, real_root = self.node("a"), [], self.root
        nobody = socket.create_server(("127.0.0.1", 0))
        address = "127.0.0.1:{}".format(nobody.getsockname()[1])
        nobody.close()

        def root():
            made = real_root()
            made.tk = ThreadNotes(made.tk, calls)
            return made

        profiles.save(Profile("Omar", str(self.tmp / "o"), last_address=address), self.home)
        with mock.patch.object(self, "root", root):
            start = self.start()
        self.press(start, "Join again")
        self.pump_start(start, lambda: start.form.button["text"] == "Connect", 10, "refused")
        start.form.address.entry.delete(0, "end")
        start.form.address.entry.insert(0, f"127.0.0.1:{a.port}")
        self.press(start, "Connect")
        self.assertIsNotNone(start.run())
        self.assertGreater(len(calls), 200, "nothing was noted")
        self.assertEqual({t.name for t in calls if t is not threading.main_thread()}, set())

    def test_first_person(self):
        """G11.12: start as the first person, also while a connection attempt is still waiting for its answer."""
        profiles.save(Profile("Omar", str(self.tmp / "o")), self.home)
        start = self.start(SLOW_HELLO)
        self.press(start, "Join the others")
        self.assertRegex(" ".join(self.words(start)), rf"give the others your address, .*{start.node.port}")
        start.form.address.entry.insert(0, f"127.0.0.1:{self.silent_server()}")
        self.press(start, "Connect")
        t0 = time.monotonic()
        self.press(start, "Start as the first person")
        node = start.run()
        self.assertLess(time.monotonic() - t0, 2, "it waited for the other computer")
        self.assertFalse(node.stopping.is_set())
        self.assertEqual(self.problems, [])

    def test_closing(self):
        """G11.12: closing a start page while it connects stops the node at once. Ctrl+C does the same."""
        def interrupted():
            raise KeyboardInterrupt

        for how in ("close", "ctrl+c"):
            with self.subTest(how=how):
                profiles.save(Profile("Omar", str(self.tmp / "o"), last_address=f"127.0.0.1:{self.silent_server()}"), self.home)
                start = self.start(SLOW_HELLO)
                start.root.report_callback_exception = start._callback_failed
                self.press(start, "Join again")
                start.root.after(50, interrupted if how == "ctrl+c" else start.close)
                t0 = time.monotonic()
                self.assertIsNone(start.run())
                self.assertLess(time.monotonic() - t0, 4)
                self.assertTrue(start.node._stopped.is_set())
                self.assertFalse(start._thread.is_alive())

    def test_port_in_use(self):
        """G11.12: another program uses the port: a message, and a button that takes a free one."""
        a = self.node("a")
        profiles.save(Profile("Omar", str(self.tmp / "o"), port=a.port), self.home)
        start = self.start()
        for _ in range(2):                      # the second time there is still only one such button
            with self.assertLogs("peersync.ui.start", "WARNING"):
                self.press(start, "Start as the first person")
            self.assertRegex(" ".join(self.words(start)), f"can't start on port {a.port}: .*already open in another window")
        self.press(start, "Use another free port")
        node = start.run()
        self.assertNotIn(node.port, (0, a.port))
        self.assertEqual(self.problems, [])

    def test_main(self):
        """G11.12: the real main(): from "welcome back" to the main window, and out again."""
        a = self.node("a")
        profiles.save(Profile("Omar", str(self.tmp / "o"), port=0, last_address=f"127.0.0.1:{a.port}", colours="dark"), self.home)
        seen = []

        def driver(root):
            texts = [w["text"] for w in everything(root) if isinstance(w, (tk.Label, tk.Button))]
            if "Join again" in texts and not seen:
                seen.append("start page")
                next(w for w in everything(root) if isinstance(w, tk.Button) and w["text"] == "Join again").invoke()
            elif "Send" in texts and a.peers() and len(seen) == 1:
                seen.append((root.title(), root["background"]))
            elif len(seen) == 2:
                root.tk.call(*root.protocol("WM_DELETE_WINDOW").split())
                return True

        code, errors = self.run_main([], driver)
        self.assertEqual((code, errors), (0, ""))
        self.assertEqual(seen, ["start page", ("PeerSync – Omar", widgets.THEMES["dark"].background)])
        left = wait_until(lambda: next((e for e in list(a.events.queue) if e.kind == "peer_left"), None), 2, "bye")
        self.assertEqual(left.data["reason"], "bye")

    def test_name_skips_the_pages(self):
        """G11.12: with --name the main window opens at once, and no profile is read or written."""
        def driver(root):
            if any(isinstance(w, tk.Button) and w["text"] == "Send" for w in everything(root)):
                root.tk.call(*root.protocol("WM_DELETE_WINDOW").split())
                return True

        with mock.patch.object(start_module, "StartWindow", side_effect=AssertionError("a start page")), \
                mock.patch.object(profiles, "load", side_effect=AssertionError("read")), \
                mock.patch.object(profiles, "save", side_effect=AssertionError("written")):
            result = self.run_main(["--name", "X", "--dir", str(self.tmp / "x"), "--port", "0"], driver)
        self.assertEqual(result, (0, ""))
        self.assertFalse(self.home.exists())


# The real program with only `--ui gui`, in a window that nobody sees. It creates a profile if there is none, starts as
# the first person and then says where it runs. It ends when its input is closed.
SECOND_WINDOW = """
import sys, threading, tkinter as tk
import main
from peersync.ui import gui, start, widgets
name, port = sys.argv[1], int(sys.argv[2])
main.DEFAULT_PORT = port
real_window, real_gui = gui.open_window, gui.Gui
closed = threading.Event()
threading.Thread(target=lambda: (sys.stdin.read(), closed.set()), daemon=True).start()

def everything(widget):
    return [widget, *(w for child in widget.winfo_children() for w in everything(child))]

def open_window():
    root = real_window()
    root.attributes("-alpha", 0.0)
    def drive():
        buttons = {w["text"]: w for w in everything(root) if isinstance(w, tk.Button)}
        if "Create profile" in buttons:
            next(w for w in everything(root) if isinstance(w, tk.Entry)).insert(0, name)
            buttons["Create profile"].invoke()
        elif "Start as the first person" in buttons:
            buttons["Start as the first person"].invoke()
            return
        root.after(20, drive)
    root.after(20, drive)
    return root

def Gui(node, root, profile, home):
    window = real_gui(node, root, profile, home)
    def watch():
        root.after(20, watch) if not closed.is_set() else window.close()
    watch()
    print(home.name, node.name, node.port, node.data_dir.name, flush=True)
    return window

gui.open_window, gui.Gui = open_window, Gui
sys.exit(main.main(["--ui", "gui", "--host", "127.0.0.1"]))
"""


class TestSeveralPrograms(StartTestCase):

    def program(self, *args) -> subprocess.Popen:
        env = {**os.environ, "USERPROFILE": str(self.tmp), "HOME": str(self.tmp), "PYTHONIOENCODING": "utf-8"}
        process = subprocess.Popen([sys.executable, *args], cwd=ROOT, env=env, text=True, encoding="utf-8",
                                   stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)

        def close():
            if process.poll() is None:
                process.kill()
            process.communicate(timeout=10)

        self.addCleanup(close)
        return process

    def says(self, process) -> str:
        """The next line of its output."""
        lines = []
        reader = threading.Thread(target=lambda: lines.append(process.stdout.readline()), daemon=True)
        reader.start()
        reader.join(20)
        if not lines or not lines[0]:
            process.kill()
            self.fail(f"no answer: {process.communicate(timeout=10)[1]}")
        return lines[0].strip()

    def two_ports(self) -> int:
        """A free port, with the next one free too."""
        for _ in range(50):
            port = free_port()
            with contextlib.suppress(OSError, OverflowError), socket.create_server(("127.0.0.1", port + 1)):
                return port
        self.fail("no two free ports next to each other")

    def test_two_windows(self):
        """G11.15: a second window is another person: own folder, profile, log and port. A killed one frees its folder."""
        self.root().destroy()                   # skips the test without a display
        port = str(self.two_ports())
        first = self.program("-c", SECOND_WINDOW, "Alice", port)
        self.assertEqual(self.says(first), f"PeerSync Alice {port} PeerSync")
        second = self.program("-c", SECOND_WINDOW, "Bob", port)
        self.assertEqual(self.says(second), f"PeerSync-2 Bob {int(port) + 1} PeerSync-2")
        for folder, name in (("PeerSync", "Alice"), ("PeerSync-2", "Bob")):
            self.assertEqual(profiles.load(self.tmp / folder).name, name)
            self.assertTrue((self.tmp / folder / "node.log").is_file())
        first.kill()                            # no chance to clean up
        first.wait(10)
        third = self.program("-c", SECOND_WINDOW, "nobody", port)
        self.assertEqual(self.says(third), f"PeerSync Alice {port} PeerSync", "welcome back, with the first profile")
        for process in (second, third):
            _, errors = process.communicate(timeout=10)
            self.assertEqual((process.returncode, errors), (0, ""))

    def test_same_dir(self):
        """G11.15: a second program with the same --dir ends with a clear message, and the first one goes on."""
        args = [str(ROOT / "main.py"), "--name", "A", "--port", "0", "--host", "127.0.0.1", "--dir", str(self.tmp / "d")]
        first = self.program(*args)
        self.assertRegex(self.says(first), "PeerSync: A ")
        log_before = (self.tmp / "d" / "node.log").read_bytes()
        second = self.program(*args)
        output, errors = second.communicate(timeout=20)
        self.assertEqual((second.returncode, output), (1, ""))
        self.assertRegex(errors, "^error: can't use the folder .*: another PeerSync on this computer is using it\n$")
        self.assertEqual((self.tmp / "d" / "node.log").read_bytes(), log_before)
        _, errors = first.communicate("/quit\n", timeout=20)
        self.assertEqual((first.returncode, errors), (0, ""))
        third = self.program(*args)
        self.assertRegex(self.says(third), "PeerSync: A ")
        third.communicate("/quit\n", timeout=20)
        self.assertEqual(third.returncode, 0, "the folder is free again")

    def test_own_home(self):
        """G11.15: the first free folder is taken. If none can be created, the start page explains it later."""
        homes = [profiles.own_home(self.home) for _ in range(3)]
        for _, _, lock in homes:
            self.addCleanup(lock.close)
        self.assertEqual([(home.name, before) for home, before, _ in homes], [("home", 0), ("home-2", 1), ("home-3", 2)])
        with self.assertRaisesRegex(profiles.FolderInUse, "another PeerSync"):
            profiles.lock_folder(self.home, "window.lock")
        homes[1][2].close()
        home, before, lock = profiles.own_home(self.home)
        self.addCleanup(lock.close)
        self.assertEqual((home.name, before), ("home-2", 1), "the closed one is free")
        (self.tmp / "file").write_text("x")
        self.assertEqual(profiles.own_home(self.tmp / "file"), (self.tmp / "file", 0, None))

    def test_try_again_after_a_failed_start(self):
        """G11.15: the port was in use, then another one is taken: our own lock doesn't stop the second attempt."""
        a = self.node("a")
        profiles.save(Profile("Omar", str(self.tmp / "o"), port=a.port), self.home)
        seen = []

        def driver(root):
            buttons = {w["text"]: w for w in everything(root) if isinstance(w, tk.Button)}
            if "Use another free port" in buttons and len(seen) == 1:
                seen.append("port")
                buttons["Use another free port"].invoke()
            elif "Start as the first person" in buttons and not seen:
                seen.append("start")
                buttons["Start as the first person"].invoke()
            elif "Send" in buttons:
                with self.assertRaises(profiles.FolderInUse):
                    profiles.lock_folder(self.tmp / "o", "node.lock")
                seen.append("window")
                root.tk.call(*root.protocol("WM_DELETE_WINDOW").split())
                return True

        locks, real = [], profiles.lock_folder

        def lock_folder(folder, name):
            locks.append(real(folder, name))
            return locks[-1]

        with mock.patch.object(profiles, "lock_folder", lock_folder), mock.patch("main.lock_folder", lock_folder), \
                self.assertLogs("peersync.ui.start", "WARNING"):
            self.assertEqual(self.run_main([], driver), (0, ""))
        self.assertEqual(seen, ["start", "port", "window"])
        self.assertEqual([lock.closed for lock in locks], [True] * 3, "the profile's folder, and the node's folder twice")


class TestConnectFromWindow(WindowTestCase):

    def test_connect(self):
        """G11.12: connect from the running window: a wrong address says why, the right one joins and is remembered."""
        a, d = self.node("a"), self.node("d")
        gui = self.window(d)
        gui.profile, gui.home = Profile("n", str(self.tmp / "d")), self.tmp / "home"
        self.pump(gui, lambda: "connect" in gui.room.places, 2, "the panel")
        self.click(gui.room, "connect")
        gui.form.address.entry.insert(0, "nonsense:x")
        gui.form.go()
        self.assertIn("An address looks like", gui.form.error["text"])
        for port, expected in ((d.port, "Could not connect"), (a.port, "")):       # first ourselves
            gui.form.address.entry.delete(0, "end")
            gui.form.address.entry.insert(0, f"127.0.0.1:{port}")
            t0 = time.monotonic()
            gui.form.go()
            self.assertLess(time.monotonic() - t0, 0.5, "it waited for the answer")
            self.pump(gui, lambda: gui.form is None or gui.form.button["text"] == "Connect", 5, "an answer")
            if expected:
                self.assertIn(expected, gui.form.error["text"])
        self.assertEqual((gui.page, gui.form), ("", None), "back to the files")
        self.pump(gui, lambda: self.people(gui).get(a.node_id) == ("n", "Online"), 2, "shown in the panel")
        self.assertEqual(profiles.load(gui.home).last_address, f"127.0.0.1:{a.port}")
        self.assertEqual(self.problems, [])


class TestLoad(WindowTestCase):

    def test_download_animation_and_chat(self):
        """G11.13: a download of 2,000 pieces from 3 people, 10 people and 500 messages: nothing takes over 50 ms."""
        nodes = self.cluster(11, hooks={i: TestHooks(delay_per_chunk_s=0.005) for i in range(3)})
        d, sources, others = nodes[10], nodes[:3], nodes[3:10]
        path = make_random_file(self.tmp / "f", 2000 * SMALL.CHUNK_SIZE, seed=1113)
        file_id = self.share_from(sources, d, path)
        gui = self.window(d)
        gui.room._animate = True                # also if this computer has animations switched off
        self.pump(gui, lambda: "download" in gui.room.places and len(gui.state.peers) == 10, 5, "file and people shown")
        ticks, steps, moving, real_tick, real_move = [], [], [], gui._tick, gui.room.move

        def timed(real, times):
            def run():
                t0 = time.perf_counter()
                real()
                times.append(time.perf_counter() - t0)
                moving.append(len(gui.room._flying))
            return run

        gui._tick, gui.room.move = timed(real_tick, ticks), timed(real_move, steps)
        sent = []

        def chat():
            for i in range(500):
                sent.append(others[i % 7].send_broadcast(f"message {i} " + "word " * (i % 40)))

        gui.download()
        self.pump(gui, lambda: (gui.state.download_of(file_id).percent or 0) > 5, 5, "it runs")
        writer = threading.Thread(target=chat, name="test-chat", daemon=True)
        writer.start()
        end, kept = time.monotonic() + 40, gui.state.conversation(None)
        while (gui.state.download_of(file_id).state == "running" or gui.state.changed
               or sum(line.kind == "in" for line in kept.lines) < 500):
            self.assertLess(time.monotonic(), end, "not finished in time")
            gui.root.tk.dooneevent(_tkinter.DONT_WAIT)
        writer.join(5)
        row = gui.state.download_of(file_id)
        self.assertEqual((row.state, sum(row.per_peer.values())), ("done", 2000), row.detail)
        self.assertEqual(set(row.per_peer), {n.node_id for n in sources}, "all three sent something")
        (saved,) = (d.data_dir / "downloads").iterdir()
        self.assertEqual(sha256_file(saved), sha256_file(path))
        texts = [text for text in self.chat(gui) if "message " in text]
        self.assertEqual(len(texts), 500)
        self.assertEqual(sorted(int(text.split()[2]) for text in texts), list(range(500)), "each one exactly once")
        self.assertEqual(sum(fill in {gui.look.c.wires[gui.state.wire(n.node_id)].colour for n in sources}
                             for fill in self.squares(gui)), len(self.squares(gui)), "all squares have a colour of a sender")
        self.assertGreater(len(steps), 30, "the animation didn't run")
        self.assertGreater(max(moving), 1)
        self.assertLessEqual(max(moving), 3 * widgets.MAX_FLYING)
        self.assertEqual(self.problems, [])
        self.assertLess(max(ticks), 0.050, f"slowest ticks: {sorted(ticks)[-5:]}")
        self.assertLess(max(steps), 0.050, f"slowest animation steps: {sorted(steps)[-5:]}")


class TestReadable(StartTestCase):

    LONG = "W" * MAX_NAME_CHARS

    def check(self, root, what, hiding=()) -> None:
        """No text and no button is cut off, covered, or drawn over another one. `hiding`: the widgets that cover the
        others on purpose, as a tab or page. What is completely behind them doesn't count."""
        root.update()
        hiding = [self.box(w) for w in hiding if w.winfo_viewable()]
        for widget in everything(root):
            if not widget.winfo_viewable():
                continue
            box = self.box(widget)
            if any(inside(box, h) and h in map(self.box, self.above(widget, root)) for h in hiding):
                continue
            if isinstance(widget, (tk.Button, tk.Label, tk.Entry)):
                name = f"{what}: {widget.winfo_class()} {str(widget.cget('text') if 'text' in widget.keys() else '')[:40]!r}"
                parent = widget
                while parent is not root:       # inside everything around it
                    parent = parent.master
                    self.assertTrue(inside(box, self.box(parent)), f"{name} is cut off: {box} in {self.box(parent)}")
                self.assertFalse([w for w in self.above(widget, root) if overlap(self.box(w), box) and w is not hint_of(widget)],
                                 f"{name} is covered")
                if not isinstance(widget, tk.Entry):
                    lines = widget["text"].split("\n")
                    used = tk.font.nametofont(str(widget["font"]), root)        # a copy could have another size
                    if int(str(widget["wraplength"])) == 0:
                        self.assertLessEqual(max(map(used.measure, lines)), widget.winfo_width(), f"{name} is too wide")
                    self.assertGreaterEqual(widget.winfo_height(), min(widget.winfo_reqheight(), used.metrics("linespace")), name)
                    if int(str(widget["wraplength"])):
                        self.assertGreaterEqual(widget.winfo_height(), widget.winfo_reqheight(), f"{name} is too low")
            elif isinstance(widget, tk.Canvas):
                self.check_canvas(widget, root, what, hiding)

    def check_canvas(self, canvas, root, what, hiding) -> None:
        texts, own = [], self.box(canvas)
        above = [self.box(w) for w in self.above(canvas, root)]
        scrolls = isinstance(canvas, widgets.SpeedPage)
        for item in canvas.find_all():
            if canvas.type(item) != "text" or not canvas.itemcget(item, "text"):
                continue
            text = canvas.itemcget(item, "text")
            x0, y0, x1, y1 = canvas.bbox(item)
            box = own[0] + x0 + 2, own[1] + y0 + 2, own[0] + x1 - 2, own[1] + y1 - 2       # bbox adds a little
            if any(inside(box, h) and h in above for h in hiding):
                continue
            limits = own if not scrolls else (own[0], -9999, own[2], 9999)
            self.assertTrue(inside(box, limits), f"{what}: {text[:40]!r} is cut off: {box} in {limits}")
            self.assertFalse([b for b in above if overlap(b, box)], f"{what}: {text[:40]!r} is covered")
            air = (y1 - y0) / (text.count("\n") + 1) * 0.1    # above and below the letters
            letters = box[0], box[1] + air, box[2], box[3] - air
            for other, there in texts:
                self.assertFalse(overlap(there, letters), f"{what}: {text[:40]!r} is over {other[:40]!r}")
            texts.append((text, letters))
        self.assertTrue(texts or not isinstance(canvas, (widgets.Room, widgets.SpeedPage)), f"{what}: no text found")

    @staticmethod
    def box(widget) -> tuple[int, int, int, int]:
        x, y = widget.winfo_rootx(), widget.winfo_rooty()
        return x, y, x + widget.winfo_width(), y + widget.winfo_height()

    @staticmethod
    def above(widget, root) -> list[tk.Misc]:
        """The visible widgets in front of this one: later ones in the stacking order of any widget around it."""
        found = []
        while widget is not root:
            order = [str(w) for w in root.tk.splitlist(root.tk.call("winfo", "children", widget.master._w))]
            found += [w for w in widget.master.winfo_children() if w.winfo_viewable()
                      and order.index(str(w)) > order.index(str(widget))]
            widget = widget.master
        return found

    def test_waiting(self):
        """G11.16: a waiting download says so and keeps its pieces. The words change with the next piece or the end."""
        widgets.prepare_windows()
        for percent in (100, 150):
            with self.subTest(percent=percent), mock.patch.object(tk.Tk, "winfo_fpixels", lambda root, distance: 0.96 * percent):
                node = FakeNode()
                gui = self.window(node)
                if gui.root.winfo_screenheight() < gui.look.p(600):
                    self.skipTest("this screen is too small for this scaling")
                size = gui.root.minsize()
                gui.root.geometry("{}x{}".format(*size))
                self.pump(gui, lambda: (gui.root.winfo_width(), gui.root.winfo_height()) == size, 2, "the size")
                people = [f"{i:032x}" for i in range(2)]
                self.put(node, *(joined(p, "Ann") for p in people), file_event("5" * 64, "f.bin", people),
                         started("t", "f.bin", people, "5" * 64), progress("t", 1035, 2000, {people[0]: 1000, people[1]: 35}))
                self.settle(gui, node)
                running, squares = self.title(gui), self.squares(gui)
                self.assertIn("1035 of 2000 pieces are here", running)
                self.put(node, waiting("t"))
                self.settle(gui, node)
                expected = ("Waiting for the others to come back", "1035 of 2000 pieces are here. "
                            "The download goes on by itself. It stops if nobody is back within 2 minutes.")
                self.assertEqual((self.title(gui), self.title(gui, "below")), expected)
                self.assertEqual(self.squares(gui), squares, "the pieces stay")
                self.check(gui.root, f"waiting at {percent} %", [gui.chat])
                self.put(node, progress("t", 1036, 2000, {people[0]: 1001, people[1]: 35}))
                self.settle(gui, node)
                self.assertIn("1036 of 2000 pieces are here", self.title(gui))
                self.put(node, waiting("t"), Event("transfer_failed", dict(transfer_id="t", reason="nobody came back")))
                self.settle(gui, node)
                self.assertEqual((self.title(gui), self.title(gui, "below")), ("The download did not work", "nobody came back"))
                gui.close()

    def test_smallest_window(self):
        """G11.14: at 800 x 600 with the longest names, on every page, no text or button is cut off or covered."""
        widgets.prepare_windows()
        for percent in (100, 150):
            with self.subTest(percent=percent), mock.patch.object(tk.Tk, "winfo_fpixels", lambda root, distance: 0.96 * percent):
                self.check_window()

    def check_window(self) -> None:
        node = FakeNode()
        node.name = self.LONG
        node.shared = [shared("5" * 64, "M" * 200 + ".pdf", 10**12)]
        gui = self.window(node)
        gui.profile, gui.home = Profile(self.LONG, "D:/" + "folder" * 40, last_address="255.255.255.255:65535"), self.tmp / "home"
        gui._new_address(["255.255.255.255", "254.254.254.254", "253.253.253.253", "252.252.252.252"])
        gui._last_address = time.monotonic() + 1000         # keeps this address
        people = [f"{i:032x}" for i in range(9)]
        self.put(node, *(joined(p, self.LONG) for p in people), message(people[0], "x" * 900),
                 *(message(p, "y" * 900, private=True) for p in people for _ in range(1001)),
                 *(file_event(f"{i:064x}", "N" * 200, people, 10**12) for i in range(12)),
                 started("t", "N" * 200, people[:8], f"{0:064x}"), progress("t", 1000, 5000, dict.fromkeys(people[:8], 125)))
        self.settle(gui, node)
        if gui.root.winfo_screenwidth() < gui.look.p(widgets.WIDE) or gui.root.winfo_screenheight() < gui.look.p(600):
            self.skipTest("this screen is too small for this scaling")
        sizes = [gui.root.minsize(), (gui.look.p(widgets.WIDE), gui.look.p(600)), (gui.look.p(widgets.WIDE) - 1, gui.look.p(640))]
        for colours in ("light", "dark"):
            gui.set_colours(colours)
            for width, height in sizes:
                gui.root.geometry(f"{width}x{height}")
                self.pump(gui, lambda: (gui.root.winfo_width(), gui.root.winfo_height()) == (width, height), 2, "the size")
                for tab in ("files", "chat"):
                    gui.show_tab(tab)
                    for file_id in (f"{0:064x}", f"{1:064x}", "5" * 64):
                        gui.pick(file_id)
                        gui.state.toast = None
                        self.check(gui.root, f"{colours} {width}x{height} {tab} {file_id[-1]}", [gui.chat])
                for page in ("speed", "settings", "connect"):
                    gui.show_page(page)
                    self.check(gui.root, f"{colours} {width}x{height} {page}", [gui.page_frame])
                    if page == "connect":
                        gui.form.failed("x " * 150)
                        self.check(gui.root, f"{colours} {width}x{height} {page} with a message", [gui.page_frame])
                    gui.show_page(page)
        self.assertEqual(self.problems, [])

    def test_place_on_the_screen(self):
        """G11.14: the window opens completely on the screen, above the taskbar, and the main window stays there."""
        profiles.save(Profile("Omar", str(self.tmp / "o")), self.home)
        start = self.start()
        start.root.update()
        x0, y0, x1, y1 = self.box(start.root)
        width, height, p = start.root.winfo_screenwidth(), start.root.winfo_screenheight(), start.look.p
        self.assertTrue(inside((x0, y0 - p(30), x1, y1), (0, 0, width, height - p(48))), f"{(x0, y0, x1, y1)} on {width}x{height}")
        start.root.geometry(f"{p(900)}x{p(610)}+{p(50)}+{p(20)}")
        start.root.update()
        before = self.box(start.root)
        self.press(start, "Start as the first person")
        gui = Gui(start.run(), start.root, start.profile, self.home)
        gui.root.update()
        self.assertEqual(self.box(gui.root), before)
        gui.close()
        for thread in gui._threads:
            thread.join(5)

    def test_start_pages(self):
        """G11.14: the same for the start pages, with a long message on each."""
        start = self.start()
        width, height = start.root.minsize()
        start.root.geometry(f"{width}x{height}")
        start.root.update()
        long = "Something went wrong: " + "word " * 60
        self.check(start.root, "create")
        start.form.fail(long)
        self.check(start.root, "create with a message")
        start.form.name.entry.insert(0, self.LONG)
        self.press(start, "Create profile")
        self.check(start.root, "join")
        start.form.failed(long)
        self.check(start.root, "join with a message")
        for last in (None, "255.255.255.255:65535"):
            start.profile = dataclasses.replace(start.profile, last_address=last)
            start.show_back()
            self.check(start.root, "welcome back")
            start.form.buttons(("Use another free port", lambda: None, "plain"))
            start.form.fail(long)
            self.check(start.root, "welcome back with a message")
        self.assertEqual(self.problems, [])

    @unittest.skipUnless(os.name == "nt", "Segoe UI is the font of Windows")
    def test_without_our_font(self):
        """G11.14: without the font files the window opens with Segoe UI."""
        code = ("import sys, pathlib; from peersync.ui import widgets, gui; from tests.test_p11_gui import FakeNode\n"
                "if sys.argv[1] == 'without': widgets.FONTS = pathlib.Path('no such folder')\n"
                "root = gui.open_window(); root.attributes('-alpha', 0.0); g = gui.Gui(FakeNode(), root); root.update()\n"
                "print(g.look.family, '/', g.look.font().actual('family')); g.close(); g._threads[0].join(5)")
        for how, family in (("without", "Segoe UI"), ("with", "Schibsted Grotesk")):
            done = subprocess.run([sys.executable, "-c", code, how], cwd=ROOT, capture_output=True, text=True, timeout=30)
            self.assertEqual((done.stdout.strip(), done.stderr), (f"{family} / {family}", ""))


def hint_of(entry) -> tk.Misc | None:
    """The hint in an empty field lies on the field."""
    return entry.master.master._hint if isinstance(entry.master.master, widgets.Field) else None


def inside(box, around) -> bool:
    return box[0] >= around[0] and box[1] >= around[1] and box[2] <= around[2] and box[3] <= around[3]


def overlap(a, b) -> bool:
    return a[0] < b[2] and b[0] < a[2] and a[1] < b[3] and b[1] < a[3]


