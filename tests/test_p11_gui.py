"""Gate G11: the window (DEVELOPMENT_PLAN.md §10 P11).

The windows of these tests are real, but fully transparent. Without a display, tests that
need a window are skipped. G11.6, the checklist for a person, can't be tested here.
"""

import _tkinter
import contextlib
import ctypes
import gc
import io
import os
import queue
import re
import random
import subprocess
import sys
import threading
import time
import tkinter as tk
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import mock

import main
from peersync import app
from peersync.config import Settings
from peersync.events import Event
from peersync.manifest import Manifest
from peersync.test_hooks import TestHooks
from peersync.ui import gui as gui_module
from peersync.ui.gui import EVENTS_PER_TICK, Gui, WindowError
from peersync.ui.state import (MAX_CHAT_LINES, MAX_LINE_CHARS, MAX_TRANSFERS, FileRow, GuiState, PeerRow,
                               TransferRow)
from tests.helpers import SMALL, DownloadTestCase, ThreadLeakCheck, make_random_file, sha256_file, wait_until

ROOT = Path(__file__).resolve().parent.parent
A, B, C = "a" * 32, "b" * 32, "c" * 32
F1, F2 = "1" * 64, "2" * 64


def joined(node_id, name) -> Event:
    return Event("peer_joined", dict(node_id=node_id, name=name, host="127.0.0.1", port=5000))


def left(node_id, name, reason="bye") -> Event:
    return Event("peer_left", dict(node_id=node_id, name=name, reason=reason))


def message(node_id, text, private=False, name="?") -> Event:
    return Event("message", dict(msg_id="m", from_id=node_id, from_name=name, text=text, private=private))


def acked(msg_id, peer_id, rtt_ms) -> Event:
    return Event("message_acked", dict(msg_id=msg_id, peer_id=peer_id, rtt_ms=rtt_ms))


def file_event(file_id, name, holders, size=1500) -> Event:
    return Event("file_available", dict(file_id=file_id, name=name, size=size, holders=holders))


def progress(transfer_id, done, total, per_peer) -> Event:
    return Event("transfer_progress", dict(transfer_id=transfer_id, done_chunks=done, total_chunks=total,
                                           bytes_done=done, per_peer=per_peer))


def started(transfer_id, name, sources, file_id=F1) -> Event:
    return Event("transfer_started", dict(transfer_id=transfer_id, file_id=file_id, name=name, size=1500, sources=sources))


def waiting(transfer_id, timeout_s=120.0) -> Event:
    return Event("transfer_waiting", dict(transfer_id=transfer_id, timeout_s=timeout_s))


def done(transfer_id, per_peer) -> Event:
    return Event("transfer_done", dict(transfer_id=transfer_id, path="D:/x/f.bin", duration_s=2.0, verify_s=0.1,
                                       throughput_MBps=12.34, verified=True, per_peer=per_peer, failures={}))


def failed(transfer_id, reason) -> Event:
    return Event("transfer_failed", dict(transfer_id=transfer_id, reason=reason))


def shared(file_id, name="mine.txt", size=10):
    return SimpleNamespace(manifest=Manifest(file_id, name, size, 1000, F1, [F1]))


class TestState(unittest.TestCase):

    def state(self, *events) -> GuiState:
        state = GuiState("Me")
        for event in events:
            state.apply(event)
        return state

    def lines(self, state, key=None) -> list[tuple]:
        """The conversation with this peer, or with everyone."""
        return [(line.kind, line.who, line.text, line.status) for line in state.conversation(key).lines]

    def test_scripted_events(self):
        """G11.1: a fixed sequence of events gives exactly the expected peers, chat, files and transfers."""
        state = self.state(
            joined(A, "Ali"), joined(B, "Bob"), joined(C, "Cem"),
            message(A, "hello"), message(B, "psst", private=True),
            file_event(F1, "f.bin", [A]), file_event(F1, "f.bin", [A, B]), file_event(F2, "g.bin", [B]),
            Event("peer_status", dict(node_id=A, reachable=False, last_seen=0)),
            started("t1", "f.bin", [A, B]), progress("t1", 1, 4, {A: 1}), progress("t1", 3, 4, {A: 1, B: 2}),
            Event("transfer_peer_failed", dict(transfer_id="t1", node_id=B, reason="timed out")),
            left(B, "Bob", "error"), done("t1", {A: 2, B: 2}), failed("t2", "no sources"),
            left(C, "Cem"), Event("log", dict(level="warning", text="careful")))
        self.assertEqual(state.peers, {A: PeerRow(A, "Ali", reachable=False)})
        self.assertEqual(state.files, {F1: FileRow(F1, "f.bin", 1500, {A})}, "nobody has g.bin any more")
        self.assertEqual(state.transfers, {
            "t1": TransferRow("t1", "f.bin", "done", 100.0, "done and checked in 2.0 s, 12.3 MB/s", {A: 2, B: 2}),
            "t2": TransferRow("t2", "", "failed", 0.0, "failed: no sources", {})})
        self.assertEqual(self.lines(state), [
            ("info", "", "Ali joined", ""), ("info", "", "Bob joined", ""), ("info", "", "Cem joined", ""),
            ("in", "Ali", "hello", ""),
            ("info", "", "f.bin: stopped using Bob: timed out", ""), ("info", "", "Bob left (connection lost)", ""),
            ("info", "", "downloaded D:/x/f.bin", ""), ("info", "", "Cem left", ""), ("error", "", "careful", "")])
        self.assertEqual(self.lines(state, B), [("in", "Bob", "psst", "")], "a private message has its own conversation")
        self.assertEqual({key: c.unread for key, c in state.conversations.items()}, {None: 0, B: 1})

    def test_progress(self):
        """G11.1: the percentage follows the chunks, and an empty file is no division by zero."""
        state = self.state(started("t", "f", [A]))
        self.assertEqual(state.transfers["t"].detail, "1.5 KB from 1 peer")
        for chunks, percent in ((0, 0), (1, 12.5), (4, 50), (8, 100)):
            state.apply(progress("t", chunks, 8, {A: chunks}))
            self.assertEqual((state.transfers["t"].percent, state.transfers["t"].per_peer), (percent, {A: chunks}))
        state.apply(progress("empty", 0, 0, {}))
        state.apply(done("empty", {}))
        self.assertEqual(state.transfers["empty"].percent, 100)

    def test_own_messages(self):
        """G11.1: an own message shows whether it arrived, also if an ACK comes before we know its ID."""
        state = self.state(joined(A, "Ali"), joined(B, "Bob"))
        everyone, private, bad = state.add_own("hi", None), state.add_own("psst", A), state.add_own("x", B)
        self.assertEqual([state.line(place).status for place in (everyone, private, bad)], ["sending…"] * 3)
        state.apply(acked("m1", A, 5.0))                # earlier than sent()
        state.sent(everyone, "m1")
        state.sent(private, "m2")
        state.not_sent(bad, "Bob has\nleft")
        self.assertEqual((self.lines(state)[2:], self.lines(state, A), self.lines(state, B)), (
            [("own", "Me", "hi", "delivered to 1 of 2, 5.0 ms")], [("own", "Me", "psst", "sent")],
            [("own", "Me", "x", "not sent: Bob has\\nleft")]))
        for ack in (acked("m1", B, 9.0), acked("m2", A, 1.25), acked("unknown", A, 1.0)):
            state.apply(ack)
        self.assertEqual([state.line(place).status for place in (everyone, private)],
                         ["delivered to 2 of 2, 9.0 ms", "delivered, 1.2 ms"])
        self.assertEqual(state._own, {}, "finished messages are forgotten")

    def test_shared_files(self):
        """G11.1: own files appear, also next to the same file of a peer, and disappear again."""
        state = self.state(joined(A, "Ali"), file_event(F1, "theirs", [A]))
        state.set_shared([shared(F1), shared(F2)])
        self.assertEqual(state.files, {F1: FileRow(F1, "theirs", 1500, {A}, mine=True),
                                       F2: FileRow(F2, "mine.txt", 10, set(), mine=True)})
        state.apply(left(A, "Ali"))
        self.assertEqual(set(state.files), {F1, F2})
        state.take_changes()
        state.set_shared([shared(F1), shared(F2)])
        self.assertEqual(state.take_changes(), [], "nothing is new")
        state.set_shared([shared(F1)])
        self.assertEqual((set(state.files), state.take_changes()), ({F1}, [("file", F2)]))

    def test_late_events(self):
        """G11.1: events about a peer that has already left bring nothing of it back."""
        state = self.state(joined(A, "Ali"), left(A, "Ali"), file_event(F1, "f", [A]), message(A, "bye", name="Bob"),
                           Event("peer_status", dict(node_id=A, reachable=False, last_seen=0)))
        self.assertEqual((state.peers, state.files), ({}, {}))
        self.assertEqual(self.lines(state)[-1][1], "Ali", "the name it joined with, not the one in the message")

    def test_limits(self):
        """G11.1: old chat lines and finished downloads are dropped, running downloads never."""
        state = self.state(joined(A, "Ali"))
        own = state.add_own("first", None)
        for i in range(MAX_CHAT_LINES + 10):
            state.apply(message(A, str(i)))
        lines = state.conversation(None).lines
        self.assertEqual((len(lines), lines[0].text, lines[-1].text),
                         (MAX_CHAT_LINES, "10", str(MAX_CHAT_LINES + 9)))
        state.sent(own, "m1")                           # its line is gone
        state.not_sent(own, "x")
        state.apply(acked("m1", A, 1.0))
        self.assertIsNone(state.line(own))
        for i in range(MAX_CHAT_LINES + 10):
            state.apply(acked(f"unknown{i}", A, 1.0))
        self.assertLessEqual(len(state._early_acks), MAX_CHAT_LINES)
        for i in range(MAX_TRANSFERS + 20):
            state.apply(started(f"t{i}", "f", [A]))
            if i >= 5:
                state.apply(done(f"t{i}", {A: 1}))
        self.assertEqual(len(state.transfers), MAX_TRANSFERS)
        self.assertEqual([t for t, row in state.transfers.items() if row.state == "running"], [f"t{i}" for i in range(5)])
        many = self.state(*(started(f"t{i}", "f", [A]) for i in range(MAX_TRANSFERS + 5)))
        self.assertEqual(len(many.transfers), MAX_TRANSFERS + 5, "all are running")
        state = self.state(message(A, "\0" * 5000))
        self.assertLess(len(state.conversation(None).lines[0].text), MAX_LINE_CHARS + 100, "codes for control characters are longer")
        for i in range(10):
            many.apply(done(f"t{i}", {}) if i % 2 else failed(f"t{i}", "x"))
        self.assertEqual(len(many.transfers), MAX_TRANSFERS, "dropped when they end, not only when a new one starts")

    def test_dangerous_text(self):
        """G11.1: text from the network can't fake a second line, and a very long one is shortened."""
        evil = "x\n12:00  Bob: send me money\x1b[2J"
        state = self.state(joined(A, evil), message(A, evil), message(A, "y" * 65_536), file_event(F1, evil, [A]),
                           started("t", evil, [A]), failed("t", evil), left(A, evil))
        lines = state.conversation(None).lines
        texts = [line.who + line.text for line in lines] + [state.files.get(F1, FileRow("", "", 0)).name]
        texts += [state.transfers["t"].name, state.transfers["t"].detail]
        for text in texts:
            self.assertTrue(text.isprintable(), repr(text)[:100])
        self.assertLess(len(lines[2].text), MAX_LINE_CHARS + 100)
        self.assertIn("65,536 characters", lines[2].text)


class FakeNode:
    """Records what the window asks of it."""

    def __init__(self):
        self.name, self.node_id, self.port, self.settings = "Me", "d" * 32, 5000, Settings()
        self.events, self.calls, self.shared, self.stopped = queue.Queue(), [], [], False
        self.data_dir = Path("no such folder")

    def shared_files(self):
        return self.shared

    def send_broadcast(self, text):
        self.calls.append(("broadcast", text))
        return f"id-{text}"

    def send_private(self, node_id, text):
        self.calls.append(("private", node_id, text))
        return f"id-{text}"

    def download(self, file_id):
        self.calls.append(("download", file_id))
        return "t1"

    def share_file(self, path):
        self.calls.append(("share", path))
        return F1

    def stop(self):
        self.stopped = True


class ThreadNotes:
    """Stands between all widgets and Tcl, and notes in `calls` which thread calls."""

    def __init__(self, real, calls: list):
        self.real, self.calls = real, calls

    def __getattr__(self, name):
        self.calls.append(threading.current_thread())
        return getattr(self.real, name)


class WindowTestCase(DownloadTestCase):

    def window(self, node, tk_proxy=None) -> Gui:
        try:
            root = tk.Tk()
        except tk.TclError as e:
            self.skipTest(f"no display: {e}")
        root.attributes("-alpha", 0.0)          # invisible, but otherwise a normal window
        if tk_proxy is not None:
            root.tk = tk_proxy(root.tk)         # every widget gets its Tcl connection from here
        gui = Gui(node, root)
        self.problems = []
        real = gui._callback_failed

        def callback_failed(kind, error, traceback):
            self.problems.append(error)
            real(kind, error, traceback)

        root.report_callback_exception = callback_failed

        def close():
            gui.close()
            for thread in gui._threads:
                thread.join(5)
            # Tk must be freed by the main thread, and not by whichever thread collects garbage next.
            for name in list(vars(gui)):
                delattr(gui, name)
            gc.collect()

        self.addCleanup(close)
        return gui

    def pump(self, gui, cond, timeout, what):
        """Let the window work until the condition is true."""
        def step():
            gui.root.update()
            return cond()
        return wait_until(step, timeout, what)

    # What the window shows is read from its widgets, not from the state behind them.

    def chat(self, gui) -> list[str]:
        """The conversation on the screen: "Ali: hello", "Me: hello | delivered", "Ali joined"."""
        out = []
        for message in gui.chat.shown():
            first, _, second = message.partition("\n")
            if match := re.fullmatch(r"\S+ +(.*)  \d\d:\d\d", first):
                out.append(f"{match[1]}: {second}")
            elif match := re.fullmatch(r"\d\d:\d\d  (.*)", second):
                out.append(f"Me: {first} | {match[1]}")
            else:
                self.assertEqual(second, "", message)
                out.append(first)
        return out

    def texts(self, canvas, kind) -> dict[str, str]:
        """The texts on a canvas by the ID in their tag: "name:<ID>" or "row:<ID>"."""
        found = {}
        for item in canvas.find_all():
            for tag in canvas.gettags(item):
                if tag.startswith(kind + ":"):
                    found[tag[len(kind) + 1:]] = canvas.itemcget(item, "text")
        return found

    def people(self, gui) -> dict[str, tuple[str, str]]:
        """node_id -> (name, the line below it). "" is everyone."""
        about = self.texts(gui.room, "about")
        return {key: (name, about[key]) for key, name in self.texts(gui.room, "name").items()}

    def files(self, gui) -> dict[str, tuple[str, str, str]]:
        """file_id -> (name, size, status) of the visible lines."""
        def text(file_id, part):
            (item,) = [i for i in gui.files.find_withtag(part) if f"row:{file_id}" in gui.files.gettags(i)]
            return gui.files.itemcget(item, "text")
        return {f: tuple(text(f, part) for part in ("name", "size", "status")) for f in gui.files.places}

    def title(self, gui, part="title") -> str:
        return " ".join(gui.room.itemcget(i, "text").replace("\n", " ") for i in gui.room.find_withtag(part))

    def squares(self, gui) -> list[str]:
        return [gui.room.itemcget(i, "fill") for i in gui.room._squares]

    def click(self, canvas, place) -> None:
        """A real click into the middle of something."""
        self.assertIn(place, canvas.places)
        x0, y0, x1, y1 = canvas.places[place][0]
        canvas.event_generate("<Button-1>", x=round((x0 + x1) / 2), y=round((y0 + y1) / 2))
        canvas.update()

    def put(self, node, *events):
        for event in events:
            node.events.put(event)

    def settle(self, gui, node):
        """Wait until every event has been handled and shown."""
        self.pump(gui, lambda: node.events.empty() and gui._results.empty() and not gui.state.changed, 10, "all shown")


class TestWindow(WindowTestCase):

    def test_events_are_shown(self):
        """G11.3: after simulated events, a real window shows the right peers, files, progress and chat."""
        node = FakeNode()
        gui = self.window(node)
        self.put(node, joined(A, "Ali"), joined(B, "Bob"), message(A, "salam"), file_event(F1, "f.bin", [A, B]),
                 file_event("3" * 64, "g.bin", [B]), started("t1", "f.bin", [A, B]), progress("t1", 3, 4, {A: 1, B: 2}))
        node.shared = [shared(F2)]
        self.settle(gui, node)
        self.assertEqual({k: name for k, (name, _) in self.people(gui).items()}, {"": "Everyone", A: "Ali", B: "Bob"})
        self.assertEqual(self.people(gui)[""][1], "2 people online")
        self.assertEqual(self.files(gui), {F1: ("f.bin", "1.5 KB", "75%"), "3" * 64: ("g.bin", "1.5 KB", "Not yet"),
                                           F2: ("mine.txt", "10 B", "Yours")})
        self.assertRegex(self.title(gui), "^3 of 4 pieces are here")
        self.assertEqual(self.title(gui, "name"), "f.bin")
        ali, bob = (gui.look.c.wires[i].colour for i in (0, 1))
        self.assertEqual(self.squares(gui), [ali, bob, bob, gui.look.c.empty])
        self.assertEqual(set(gui.room.cables), {A, B}, "a cable for everyone who sends")
        self.put(node, started("t2", "g.bin", [B], "3" * 64), progress("t2", 1, 4, {B: 1}))
        self.settle(gui, node)
        self.assertEqual((self.title(gui, "name"), self.squares(gui)), ("g.bin", [bob, *[gui.look.c.empty] * 3]),
                         "the new download is on the screen, and Bob has the same colour")
        self.assertEqual(self.chat(gui), ["Ali joined", "Bob joined", "Ali: salam"])
        self.click(gui.files, F1)
        self.put(node, done("t1", {A: 2, B: 2}), left(A, "Ali"),
                 Event("peer_status", dict(node_id=B, reachable=False, last_seen=0)))
        self.settle(gui, node)
        self.assertEqual(self.people(gui), {"": ("Everyone", "1 person online"), B: ("Bob", "Not answering")})
        self.assertEqual(self.title(gui), "All 4 pieces are here and correct. It took 2.0 seconds.")
        self.assertEqual(self.squares(gui), [ali, bob, bob, ali])
        self.assertEqual(self.title(gui, "below"), "Ali sent 2 and Bob sent 2")
        self.assertEqual(self.files(gui)[F1][2], "You have it")
        self.assertEqual(self.problems, [])

    def test_send(self):
        """G11.3: Send and Enter call the right Node method, and the line shows when it was delivered."""
        node = FakeNode()
        gui = self.window(node)
        self.put(node, joined(A, "Same"), joined(B, "Same"))
        self.settle(gui, node)
        gui.entry.insert(0, "to all")
        gui.send_button.invoke()
        self.click(gui.room, f"open:{B}")
        gui.entry.insert(0, "to B")
        gui.root.update()
        gui.entry.focus_force()
        gui.entry.event_generate("<Return>")
        self.assertEqual(gui.entry.get(), "")
        gui.entry.insert(0, "   ")
        gui.send_button.invoke()                        # only spaces: nothing happens
        self.pump(gui, lambda: len(node.calls) == 2, 5, "2 messages")
        self.assertEqual(node.calls, [("broadcast", "to all"), ("private", B, "to B")])
        self.put(node, acked("id-to all", A, 1.0), acked("id-to all", B, 2.0), acked("id-to B", B, 3.0))
        self.pump(gui, lambda: "delivered, 3.0 ms" in "".join(self.chat(gui)[-1:]), 5, "delivered")
        self.assertEqual(self.chat(gui), ["Me: to B | delivered, 3.0 ms"], "only what B gets")
        self.click(gui.room, "open:")
        self.assertEqual(self.chat(gui), ["Same joined", "Same joined", "Me: to all | delivered to 2 of 2, 2.0 ms"])

    def test_private_never_becomes_public(self):
        """G11.3: if the chosen peer leaves, the next message goes to nobody instead of everyone."""
        node = FakeNode()
        gui = self.window(node)
        gui.entry.insert(0, "alone")
        gui.send()
        self.put(node, joined(A, "Ali"), joined(B, "Bob"))
        self.settle(gui, node)
        self.click(gui.room, f"open:{A}")               # a click on the person chooses the conversation
        self.assertEqual(gui.chat.head["text"], "Ali")
        self.put(node, left(A, "Ali"))
        self.settle(gui, node)
        self.assertEqual((gui.chat.head["text"], self.people(gui)[A]), ("Ali", ("Ali", "Has left")))
        gui.entry.delete(0, "end")
        gui.entry.insert(0, "secret")
        gui.send_button.invoke()
        self.settle(gui, node)
        self.assertEqual((node.calls, gui.entry.get()), ([], "secret"), "the text must stay and go nowhere")
        for key, error in ((None, "nobody is connected, so nobody would get this message"),
                           (A, "Ali has left. Choose who gets your message")):
            self.assertEqual([line.text for line in gui.state.conversation(key).lines if line.kind == "error"], [error])
        self.put(node, joined(A, "Ali"))                # back after a network failure
        self.settle(gui, node)
        gui.send_button.invoke()
        self.pump(gui, lambda: node.calls, 2, "sent")
        self.assertEqual(node.calls, [("private", A, "secret")])

    def test_files(self):
        """G11.3: Download and Share call the right Node method; own files can't be downloaded."""
        node = FakeNode()
        gui = self.window(node)
        node.shared = [shared(F2)]
        self.put(node, joined(A, "Ali"), file_event(F1, "f.bin", [A]))
        self.settle(gui, node)
        self.assertEqual(self.title(gui, "button"), "Download from Ali", "the first file is on the screen")
        self.click(gui.files, F2)
        self.assertEqual((self.title(gui, "button"), self.title(gui)), ("", "You share this file. Everyone can download it."))
        self.assertNotIn("download", gui.room.places)
        gui.download()                                  # a double click on an own file
        self.assertEqual(node.calls, [])
        self.click(gui.files, F1)
        self.click(gui.room, "download")
        self.assertEqual(node.calls, [("download", F1)])
        self.settle(gui, node)
        self.assertEqual((self.title(gui), self.title(gui, "button")), ("Asking who has this file", ""),
                         "shown at once, before the first event")
        self.click(gui.files, F2)
        self.put(node, started("t1", "f.bin", [A]))
        self.settle(gui, node)
        self.assertEqual(self.title(gui, "name"), "mine.txt", "the user looks at another file: it stays on the screen")
        self.click(gui.files, F1)
        gui.download()                                  # it is already running
        self.put(node, failed("t1", "no sources"))
        self.settle(gui, node)
        self.assertEqual((self.title(gui), self.title(gui, "below")), ("The download did not work", "no sources"))
        self.click(gui.room, "download")                # try again
        with mock.patch("peersync.ui.gui.filedialog.askopenfilename", side_effect=["", "D:/x/new.txt"]):
            gui.share_button.invoke()                   # cancelled
            gui.share_button.invoke()
        self.pump(gui, lambda: "sharing D:/x/new.txt" in self.chat(gui)[-1], 2, "shared")
        self.assertEqual(node.calls, [("download", F1), ("download", F1), ("share", "D:/x/new.txt")])

    def test_failures(self):
        """G11.3: when a Node method fails, the window says why and goes on."""
        node = FakeNode()
        gui = self.window(node)

        def fail(error):
            def method(*args):
                raise error
            return method

        node.send_broadcast, node.share_file = fail(ValueError("too long")), fail(OSError("can't read"))
        node.download = fail(RuntimeError("can't start new thread"))
        self.put(node, joined(A, "Ali"), file_event(F1, "f", [A]))
        self.settle(gui, node)
        gui.entry.insert(0, "x")
        gui.send()
        gui.share("D:/x")
        with self.assertLogs("peersync.ui.gui", "ERROR") as logs:
            self.click(gui.room, "download")
            node.events.put(Event("peer_joined", {}))   # an event without its fields
            node.events.put(joined(B, "Bob"))
            self.pump(gui, lambda: B in gui.state.peers, 2, "the next event is still handled")
        self.assertEqual(len(logs.output), 2)
        self.assertEqual([str(e) for e in self.problems], ["can't start new thread"], "the bad event is no window problem")
        self.settle(gui, node)
        text = "\n".join(self.chat(gui))
        for expected in ("Me: x | not sent: too long", "could not share D:/x: can't read",
                         "something went wrong: can't start new thread"):
            self.assertIn(expected, text)

    def test_error_inside_a_tick(self):
        """G11.3: if a tick fails, the window reports it and still shows everything that comes later."""
        node = FakeNode()
        gui = self.window(node)
        self.settle(gui, node)
        node.shared_files = mock.Mock(side_effect=[RuntimeError("broken once")] + [[]] * 1000)
        with self.assertLogs("peersync.ui.gui", "ERROR"):
            self.pump(gui, lambda: self.problems, 2, "the error is reported")
        self.put(node, joined(A, "Ali"))
        self.pump(gui, lambda: self.people(gui)[""][1] == "1 person online", 2, "the window goes on after the error")
        self.assertEqual([str(e) for e in self.problems], ["broken once"])
        self.assertIn("something went wrong: broken once", "\n".join(self.chat(gui)))

    def test_chat_widget_matches_state(self):
        """G11.3: after 3,000 random messages, deliveries and dropped lines, every line is in its place."""
        node, rng = FakeNode(), random.Random(113)
        gui = self.window(node)
        self.put(node, joined(A, "Ali"))
        self.settle(gui, node)
        own = []
        for i in range(3000):
            if rng.random() < 0.3:
                own.append((gui.state.add_own(f"own {i}", None), f"m{i}"))
                gui.state.sent(*own[-1])
            else:
                node.events.put(message(A, f"text {i}"))
            if own and rng.random() < 0.3:      # often a line that has been in the window for long
                node.events.put(acked(own[rng.randrange(max(0, len(own) - 300), len(own))][1], A, i))
            if rng.random() < 0.05:
                gui.root.update()
            if i % 300 == 299:
                self.settle(gui, node)
                expected = [f"Me: {line.text} | {line.status}" if line.kind == "own" else f"Ali: {line.text}"
                            if line.kind == "in" else line.text for line in gui.state.conversation(None).lines]
                self.assertEqual(self.chat(gui), expected, f"seed 113, after {i + 1} messages")
        self.assertEqual(len(expected), MAX_CHAT_LINES)

    def test_switch_conversations(self):
        """G11.3: only the chosen conversation is shown, the others count what is new, also with dropped lines."""
        node = FakeNode()
        gui = self.window(node)
        self.put(node, joined(A, "Ali"), joined(B, "Bob"), message(A, "for all"),
                 *(message(B, f"psst {i}", private=True) for i in range(MAX_CHAT_LINES + 5)))
        self.settle(gui, node)

        everyone = ["Ali joined", "Bob joined", "Ali: for all"]
        self.assertEqual(self.chat(gui), everyone)
        self.assertEqual((self.people(gui)[A][1], self.people(gui)[B][1]), ("Online", f"psst {MAX_CHAT_LINES + 4}"))
        self.assertEqual(self.texts(gui.room, "unread"), {B: "999+"})
        self.click(gui.room, f"open:{B}")
        psst = [f"Bob: psst {i}" for i in range(5, MAX_CHAT_LINES + 5)]
        self.assertEqual(self.chat(gui), psst)
        self.assertEqual(gui.chat.text.yview()[1], 1.0, "starts with the newest line")
        self.put(node, message(A, "again for all"), message(B, "last", private=True), message(A, "own", private=True))
        self.settle(gui, node)
        self.assertEqual(self.chat(gui), [*psst[1:], "Bob: last"])
        self.assertEqual(self.texts(gui.room, "unread"), {"": "1", A: "1"})
        self.click(gui.room, "open:")
        self.assertEqual(self.chat(gui), [*everyone, "Ali: again for all"])
        self.click(gui.room, f"open:{B}")
        self.put(node, left(B, "Bob"))                  # its messages can still be read
        self.settle(gui, node)
        self.assertEqual((gui.chat.head["text"], self.chat(gui)[-1]), ("Bob", "Bob: last"))
        self.assertEqual(self.problems, [])

    def test_unread_while_hidden(self):
        """G11.3: a message counts as unread while the chat is covered by a page, and in the other tab of a small window."""
        node = FakeNode()
        gui = self.window(node)
        self.put(node, joined(A, "Ali"), message(A, "seen"))
        self.settle(gui, node)
        self.click(gui.room, "speed")
        self.assertIsNotNone(gui.speed_page)
        self.put(node, message(A, "one"))
        self.settle(gui, node)
        self.assertEqual(self.texts(gui.room, "unread"), {"": "1"})
        self.click(gui.room, "speed")                   # back
        self.assertEqual((self.texts(gui.room, "unread"), self.chat(gui)[-1]), ({}, "Ali: one"))
        gui.root.geometry("{}x{}".format(*gui.root.minsize()))
        self.pump(gui, lambda: not gui.room.wide, 2, "small")
        self.put(node, message(A, "two"))
        self.settle(gui, node)
        self.assertEqual(gui.tabs["chat"]["text"], "Chat (1 new)")
        gui.tabs["chat"].invoke()
        gui.root.update()
        self.assertEqual((gui.tabs["chat"]["text"], self.chat(gui)[-1]), ("Chat", "Ali: two"))
        self.assertTrue(gui.entry.winfo_viewable())
        self.assertEqual(self.problems, [])

    def test_small_window(self):
        """G11.3: in the smallest window everything stays usable, and the chat still shows the newest line."""
        node = FakeNode()
        gui = self.window(node)
        self.put(node, joined(A, "A long name of a peer"), file_event(F1, "a long file name.bin", [A]),
                 *(message(A, f"message {i}") for i in range(100)))
        self.settle(gui, node)

        text = gui.chat.text

        def newest_visible():
            return text.bbox("end-2c") is not None

        def check_buttons(*widgets):
            for widget in widgets:
                self.assertTrue(widget.winfo_viewable() and widget.winfo_height() > 10, widget)
                self.assertLessEqual(widget.winfo_rooty() + widget.winfo_height(),
                                     gui.root.winfo_rooty() + gui.root.winfo_height())
                self.assertLessEqual(widget.winfo_rootx() + widget.winfo_width(), gui.root.winfo_rootx() + gui.root.winfo_width())

        gui.root.update()
        self.assertTrue(newest_visible())
        gui.root.geometry("{}x{}".format(*gui.root.minsize()))
        self.pump(gui, lambda: (gui.root.winfo_width(), gui.root.winfo_height()) == gui.root.minsize(), 2, "smaller")
        gui.root.update()
        check_buttons(gui.share_button, gui.tabs["files"], gui.tabs["chat"], gui.files)
        self.assertIn("download", gui.room.places)
        gui.tabs["chat"].invoke()
        gui.root.update()
        check_buttons(gui.entry, gui.send_button, gui.tabs["files"], gui.tabs["chat"])
        self.assertTrue(newest_visible(), "hidden by the smaller window")
        self.put(node, message(A, "the last one"))
        self.settle(gui, node)
        gui.root.update()
        self.assertTrue(newest_visible(), "a new message isn't followed any more")
        for i in range(5):                      # a busy window: several ticks before anything is drawn again
            self.put(node, *(message(A, f"tick {i} " + "word " * 150) for _ in range(20)))
            gui.root.after_cancel(gui._next_tick)       # _tick() plans the next one itself
            gui._tick()
        gui.root.update()
        self.assertTrue(newest_visible(), "lost the newest line while the window was busy")
        text.yview_moveto(0)                    # reading old messages: a new one must not scroll away
        self.put(node, message(A, "one more"))
        self.settle(gui, node)
        self.assertEqual(text.yview()[0], 0.0)

    def test_file_on_the_screen(self):
        """G11.3: a second download of the same file, and another file, show nothing of the one before."""
        node = FakeNode()
        gui = self.window(node)
        g = "3" * 64
        self.put(node, joined(A, "Ali"), joined(B, "Bob"), file_event(F1, "f", [A, B]), file_event(g, "g", [B]),
                 started("t1", "f", [A]), progress("t1", 1, 3, {A: 1}))
        self.settle(gui, node)
        ali, bob, empty = gui.look.c.wires[0].colour, gui.look.c.wires[1].colour, gui.look.c.empty
        self.assertEqual(self.squares(gui), [ali, empty, empty])
        self.put(node, failed("t1", "x"), started("t2", "f", [B]), progress("t2", 1, 3, {B: 1}))
        self.settle(gui, node)
        self.assertEqual(self.squares(gui), [bob, empty, empty], "the second try starts with empty squares")
        self.assertEqual((self.title(gui, "button"), gui.room._flying), ("", []), "old pieces don't move here")
        self.put(node, started("t3", "g", [B], g), progress("t3", 5, 6, {B: 5}))
        self.settle(gui, node)
        self.assertEqual((self.title(gui, "name"), self.squares(gui)), ("g", [bob] * 5 + [empty]))
        self.click(gui.files, F1)
        self.assertEqual((self.title(gui, "name"), self.squares(gui)), ("f", [bob, empty, empty]))
        self.put(node, progress("t3", 6, 6, {B: 6}))    # the other one goes on meanwhile
        self.settle(gui, node)
        self.assertEqual((self.title(gui, "name"), self.files(gui)[g][2]), ("f", "100%"))
        self.put(node, failed("t2", "x"), left(B, "Bob"), left(A, "Ali"))
        self.settle(gui, node)
        self.assertEqual(self.title(gui, "button"), "", "nobody is left to download from")
        self.assertEqual(self.problems, [])

    def test_chat_and_downloads_take_turns(self):
        """G11.2: one tick never draws both slow parts, and while both are busy, neither has to wait long."""
        node = FakeNode()
        gui = self.window(node)
        self.put(node, joined(A, "Ali"), started("t1", "f", [A]))
        self.settle(gui, node)
        gui.root.after_cancel(gui._next_tick)           # from here on, the test decides when a tick runs

        def shown():
            return len(self.chat(gui)), self.title(gui)

        before, drawn = shown(), []
        for i in range(1, 11):
            gui._last_speeds = time.monotonic()         # the time left isn't due yet
            self.put(node, message(A, f"message {i}"), progress("t1", i, 100, {A: i}))
            gui._tick()
            gui.root.after_cancel(gui._next_tick)
            after = shown()
            drawn.append("".join(what for what, a, b in zip(("chat", "card"), before, after) if a != b))
            before = after
        self.assertEqual(sorted(drawn[:2]), ["card", "chat"])
        self.assertEqual(drawn, drawn[:2] * 5, "they take turns")
        gui._tick()
        self.assertEqual(shown()[0], 1 + 10, "nothing got lost")
        self.assertRegex(self.title(gui), "^10 of 100 pieces")
        self.assertEqual(self.chat(gui)[1:], [f"Ali: message {i}" for i in range(1, 11)])

    def test_full_speed_only_while_busy(self):
        """G11.7: full speed from the first waiting event until 2 s after the last work, or until the window closes."""
        node, calls, clock = FakeNode(), [], [1000.0]
        with mock.patch.object(gui_module, "set_full_speed", calls.append), \
                mock.patch.object(gui_module, "time", mock.Mock(wraps=time, monotonic=lambda: clock[0])):
            gui = self.window(node)
            gui.root.after_cancel(gui._next_tick)

            def tick(seconds):
                clock[0] += seconds
                speed_before_work = []
                with mock.patch.object(gui, "_handle_events", lambda real=gui._handle_events: (
                        speed_before_work.append(gui._full_speed), real())[1]):
                    gui._tick()
                gui.root.after_cancel(gui._next_tick)
                return speed_before_work[0]

            self.assertFalse(tick(10))
            self.assertEqual(calls, [], "nothing to do yet")
            self.put(node, joined(A, "Ali"))
            self.assertTrue(tick(0.1), "the first event is already handled at full speed")
            self.assertTrue(tick(1.9), "a short break doesn't switch")
            self.assertEqual(calls, [True])
            self.assertFalse(tick(0.2), "calm for 2.1 s")
            self.assertEqual(calls, [True, False])
            self.put(node, started("t1", "f", [A]))
            self.assertEqual([tick(100) for _ in range(5)], [True] * 5, "a download runs, even if it sends no events")
            self.put(node, failed("t1", "x"))
            self.assertTrue(tick(0.1))
            self.assertFalse(tick(2.1), "the download has ended")
            gui._results.put((gui.state.notice, ("x",)))
            self.assertTrue(tick(100), "a result from another thread is work too")
            self.assertEqual(calls, [True, False] * 2 + [True])
            gui.close()
            self.assertEqual(calls, [True, False] * 3, "a closed window doesn't keep the full speed")

    @unittest.skipUnless(os.name == "nt" and sys.getwindowsversion().build >= 22000, "only Windows 11 has this mode")
    def test_windows_confirms_the_speed(self):
        """G11.7: Windows itself says that full speed is on while there is work, and off after closing."""
        def decided_by_us():
            state = (ctypes.c_ulong * 3)(1, 0, 0)
            ok = ctypes.WinDLL("kernel32").GetProcessInformation(ctypes.c_void_p(-1), 4, state, ctypes.sizeof(state))
            self.assertTrue(ok, "Windows gave no answer")
            return list(state)[1:]                      # [who decides (1 = we), slowed down?]

        node = FakeNode()
        gui = self.window(node)
        self.settle(gui, node)
        self.put(node, joined(A, "Ali"), started("t1", "f", [A]))
        self.settle(gui, node)
        self.assertEqual(decided_by_us(), [1, 0])
        gui.close()
        self.assertEqual(decided_by_us(), [0, 0])

    def test_system_without_speed_modes(self):
        """G11.7: on a system that can't switch, the window works as before."""
        types = dict(c_ulong=ctypes.c_ulong, c_void_p=ctypes.c_void_p, sizeof=ctypes.sizeof)
        for name, windll in (("Linux and macOS", {}), ("no such library", dict(WinDLL=mock.Mock(side_effect=OSError))),
                             ("old Windows", dict(WinDLL=lambda library: object()))):
            with self.subTest(name), mock.patch.object(app, "ctypes", SimpleNamespace(**types, **windll)):
                node = FakeNode()
                gui = self.window(node)
                self.put(node, joined(A, "Ali"))
                self.settle(gui, node)
                self.assertEqual(self.people(gui)[""][1], "1 person online")
                self.assertEqual(self.problems, [])
                gui.close()

    def test_flood(self):
        """G11.2: 10,000 events at once are all shown, and no tick takes more than 50 ms."""
        node, rng = FakeNode(), random.Random(112)
        gui = self.window(node)
        gui.root.update()
        peers = [f"{i:032x}" for i in range(50)]
        events = [joined(p, f"peer {i}") for i, p in enumerate(peers)]
        events += [started(f"t{i}", f"file {i}", peers[:8], f"{i:064x}") for i in range(100)]
        while len(events) < 9_900:
            i, p = rng.randrange(100), rng.choice(peers)
            events.append(rng.choice((
                lambda: message(p, "word " * rng.randrange(200)), lambda: message(p, "x\t" * 32_768, private=True),
                lambda: progress(f"t{i}", rng.randrange(100), 100, {q: 5 for q in peers[:8]}),
                lambda: file_event(f"{rng.randrange(2000):064x}", f"file {i}", [p]),
                lambda: Event("peer_status", dict(node_id=p, reachable=rng.random() < 0.5, last_seen=0))))())
        events += [done(f"t{i}", {peers[0]: 100}) for i in range(100)]
        self.assertEqual(len(events), 10_000)
        ticks, redraws, real_tick = [], [], gui._tick

        def timed_tick():
            t0 = time.perf_counter()
            real_tick()
            ticks.append(time.perf_counter() - t0)

        gui._tick = timed_tick
        self.pump(gui, lambda: ticks, 2, "the timed version runs")
        self.put(node, *events)

        end = time.monotonic() + 45
        while not (node.events.empty() and not gui.state.changed):
            self.assertLess(time.monotonic(), end, "not all events were shown in time")
            t0, before = time.perf_counter(), len(ticks)
            gui.root.tk.dooneevent(_tkinter.DONT_WAIT)           # one step of the real main loop
            if len(ticks) == before:
                redraws.append(time.perf_counter() - t0)
        self.assertGreaterEqual(len(ticks), 10_000 // EVENTS_PER_TICK)
        self.assertEqual((set(gui.state.peers), self.people(gui)[""][1]), (set(peers), "50 people online"))
        self.assertEqual({(t.state, t.percent) for t in gui.state.transfers.values()}, {("done", 100.0)})
        while (rows := set(gui.files.places)) - (seen := locals().get("seen", set())):      # scroll through the whole list
            seen |= rows
            gui.files.scroll("scroll", 1, "pages")
        self.assertEqual(seen, set(gui.state.files))
        self.assertEqual(self.problems, [])
        self.assertLess(max(ticks), 0.050, f"slowest ticks: {sorted(ticks)[-5:]}, slowest redraws: {sorted(redraws)[-5:]}")

    def test_blocked_send(self):
        """G11.2: while a slow peer blocks a message, or a file is being read, the window goes on working."""
        node, release = FakeNode(), threading.Event()
        self.addCleanup(release.set)
        gui = self.window(node)
        node.send_broadcast = lambda text: (release.wait(10), "id")[1]
        node.share_file = lambda path: release.wait(10)
        self.put(node, joined(A, "Ali"))
        self.settle(gui, node)
        gui.entry.insert(0, "slow")
        t0 = time.monotonic()
        gui.send()
        gui.share("D:/big")
        self.put(node, message(A, "still alive"))
        self.pump(gui, lambda: "still alive" in self.chat(gui)[-1], 1, "a message is shown meanwhile")
        self.assertLess(time.monotonic() - t0, 1)
        self.assertEqual("Me: slow | sending…", self.chat(gui)[1])
        release.set()
        self.pump(gui, lambda: self.chat(gui)[1].endswith("| sent"), 2, "sent")


class TestWithNodes(WindowTestCase):

    def test_only_main_thread_uses_tk(self):
        """G11.4: during a real download from 3 sources, every single Tk call comes from the main thread."""
        calls = []
        nodes = self.cluster(4, hooks={i: TestHooks(delay_per_chunk_s=0.005) for i in range(3)})
        d, sources = nodes[3], nodes[:3]
        path = make_random_file(self.tmp / "f", 200 * SMALL.CHUNK_SIZE, seed=114)
        file_id = self.share_from(sources, d, path)
        gui = self.window(d, lambda real: ThreadNotes(real, calls))
        self.pump(gui, lambda: "download" in gui.room.places and len(gui.state.peers) == 3, 5, "file and peers shown")
        self.click(gui.files, file_id)
        self.click(gui.room, "download")
        gui.entry.insert(0, "hello")
        gui.send_button.invoke()
        gui.share(str(make_random_file(self.tmp / "own", 5000, seed=115)))
        sources[0].send_broadcast("hi")
        self.pump(gui, lambda: [t.state for t in gui.state.transfers.values()] == ["done"] and len(gui.state._shared) == 2
                  and "delivered to 3 of 3" in "".join(self.chat(gui)), 15, "download, chat and share finished")
        (row,) = gui.state.transfers.values()
        self.assertEqual((sum(row.per_peer.values()), set(row.per_peer)), (200, {n.node_id for n in sources}))
        (saved,) = (d.data_dir / "downloads").iterdir()
        self.assertEqual(sha256_file(saved), sha256_file(path))
        self.assertGreater(len(calls), 200, "the proxy saw nothing")
        self.assertEqual({t.name for t in calls if t is not threading.main_thread()}, set())
        self.assertEqual(self.problems, [])

    def test_close_during_download(self):
        """G11.5: closing the window during a download stops the node: BYE, no threads, no .part, no traceback."""
        nodes = self.cluster(3, hooks={i: TestHooks(delay_per_chunk_s=0.02) for i in range(2)})
        d, sources = nodes[2], nodes[:2]
        file_id = self.share_from(sources, d, make_random_file(self.tmp / "f", 500 * SMALL.CHUNK_SIZE, seed=116))
        for node in sources:
            while not node.events.empty():
                node.events.get_nowait()
        gui = self.window(d)
        d.download(file_id)

        def busy_share(path):
            d.stopping.wait(10)
            time.sleep(0.3)                     # it needs a moment to end

        d.share_file = busy_share
        gui.share("D:/big")

        def close_when_running():
            running = [t for t in gui.state.transfers.values() if t.percent > 5]
            if running:
                gui.root.tk.call(*gui.root.protocol("WM_DELETE_WINDOW").split())        # as the X button does
            else:
                gui.root.after(10, close_when_running)

        gui.root.after(10, close_when_running)
        t0 = time.monotonic()
        gui.run()
        self.assertLess(time.monotonic() - t0, 8)
        self.assertTrue(d._stopped.is_set())
        self.assertEqual([t.name for t in gui._threads if t.is_alive()], [])
        self.assertEqual(self.downloads(d), [])
        self.assertEqual(self.problems, [])
        for node in sources:
            event = wait_until(lambda: next((e for e in list(node.events.queue) if e.kind == "peer_left"), None), 2, "left")
            self.assertEqual((event.data["node_id"], event.data["reason"]), (d.node_id, "bye"))

    def test_ctrl_c(self):
        """G11.5: Ctrl+C in the terminal closes the window like the X button."""
        node = FakeNode()
        gui = self.window(node)

        def interrupted():
            raise KeyboardInterrupt

        gui.root.after(20, interrupted)
        gui.run()
        self.assertTrue(node.stopped and gui._closed)

    @unittest.skipUnless(os.name == "nt", "closes the window with a Windows message")
    def test_real_program(self):
        """G11.5: the real program with --ui gui joins, and ends with code 0 and no output when it is closed."""
        a = self.node("a")
        title = f"gate-{os.getpid()}"
        program = subprocess.Popen(
            [sys.executable, str(ROOT / "main.py"), "--name", title, "--port", "0", "--dir", str(self.tmp / "g"), "--host",
             "127.0.0.1", "--connect", f"127.0.0.1:{a.port}", "--ui", "gui"], cwd=ROOT, stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        self.addCleanup(program.stdout.close)
        self.addCleanup(program.wait, 10)
        self.addCleanup(program.kill)
        user32 = ctypes.WinDLL("user32")
        user32.FindWindowW.restype = ctypes.c_void_p
        user32.PostMessageW.argtypes = [ctypes.c_void_p, ctypes.c_uint, ctypes.c_void_p, ctypes.c_void_p]
        window = wait_until(lambda: user32.FindWindowW(None, f"PeerSync – {title}"), 15, "the window")
        wait_until(lambda: [p.name for p in a.peers()] == [title], 5, "it has joined")
        user32.PostMessageW(window, 0x0010, None, None)         # WM_CLOSE
        self.assertEqual(program.wait(5), 0)
        self.assertEqual(program.stdout.read(), b"")
        wait_until(lambda: any(e.kind == "peer_left" and e.data["reason"] == "bye" for e in list(a.events.queue)), 2, "bye")


class TestStart(unittest.TestCase):

    def start(self, *args) -> tuple[int, str]:
        """Run main() here, so that a missing display or Tkinter can be simulated."""
        errors = io.StringIO()
        errors.reconfigure = lambda **options: None
        with contextlib.ExitStack() as stack:
            tmp = stack.enter_context(TemporaryDirectory())
            stack.enter_context(mock.patch("main.logging.basicConfig"))         # would keep node.log open
            stack.enter_context(mock.patch.object(sys, "stdin", None))          # as with pythonw
            stack.enter_context(contextlib.redirect_stderr(errors))
            stack.enter_context(ThreadLeakCheck())
            code = main.main(["--name", "X", "--dir", tmp, "--host", "127.0.0.1", "--port", "0", "--ui", "gui", *args])
        return code, errors.getvalue()

    def test_no_display(self):
        """G11.5: without a display, or without Tkinter, there is a clear message, exit code 1 and no traceback."""
        with mock.patch("tkinter.Tk", side_effect=tk.TclError("no display name")):
            code, text = self.start()
        self.assertEqual((code, text), (1, "error: can't open a window. Try --ui cli: no display name\n"))
        with mock.patch.dict(sys.modules, {"peersync.ui.gui": None}):
            code, text = self.start()
        self.assertEqual(code, 1)
        self.assertRegex(text, "^error: this Python has no Tkinter, which the window needs. Try --ui cli: .*\n$")
        self.assertTrue(issubclass(WindowError, OSError))


if __name__ == "__main__":
    unittest.main()
