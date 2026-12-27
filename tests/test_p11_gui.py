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
from peersync.ui.gui import (EVENTS_PER_TICK, EVERYONE, MAX_CHAT_LINES, MAX_LINE_CHARS, MAX_TRANSFERS, FileRow, Gui,
                             GuiState, PeerRow, TransferRow, WindowError)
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


def started(transfer_id, name, sources) -> Event:
    return Event("transfer_started", dict(transfer_id=transfer_id, file_id=F1, name=name, size=1500, sources=sources))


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

    def lines(self, state) -> list[tuple]:
        return [(line.kind, line.who, line.text, line.status) for line in state.chat]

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
            ("in", "Ali", "hello", ""), ("private", "Bob (private)", "psst", ""),
            ("info", "", "f.bin: stopped using Bob: timed out", ""), ("info", "", "Bob left (connection lost)", ""),
            ("info", "", "downloaded D:/x/f.bin", ""), ("info", "", "Cem left", ""), ("error", "", "careful", "")])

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
        self.assertEqual([line.status for line in state.chat][2:], ["sending…"] * 3)
        state.apply(acked("m1", A, 5.0))                # earlier than sent()
        state.sent(everyone, "m1")
        state.sent(private, "m2")
        state.not_sent(bad, "Bob has\nleft")
        self.assertEqual(self.lines(state)[2:], [
            ("own", "Me → Everyone", "hi", "delivered to 1 of 2, 5.0 ms"), ("own", "Me → Ali", "psst", "sent"),
            ("own", "Me → Bob", "x", "not sent: Bob has\\nleft")])
        for ack in (acked("m1", B, 9.0), acked("m2", A, 1.25), acked("unknown", A, 1.0)):
            state.apply(ack)
        self.assertEqual([line.status for line in state.chat][2:4], ["delivered to 2 of 2, 9.0 ms", "delivered, 1.2 ms"])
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
        self.assertEqual(state.chat[-1].who, "Ali", "the name it joined with, not the one in the message")

    def test_limits(self):
        """G11.1: old chat lines and finished downloads are dropped, running downloads never."""
        state = self.state(joined(A, "Ali"))
        own = state.add_own("first", None)
        for i in range(MAX_CHAT_LINES + 10):
            state.apply(message(A, str(i)))
        self.assertEqual((len(state.chat), state.chat[0].text, state.chat[-1].text),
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
        self.assertLess(len(state.chat[0].text), MAX_LINE_CHARS + 100, "codes for control characters are longer")
        for i in range(10):
            many.apply(done(f"t{i}", {}) if i % 2 else failed(f"t{i}", "x"))
        self.assertEqual(len(many.transfers), MAX_TRANSFERS, "dropped when they end, not only when a new one starts")

    def test_dangerous_text(self):
        """G11.1: text from the network can't fake a second line, and a very long one is shortened."""
        evil = "x\n12:00  Bob: send me money\x1b[2J"
        state = self.state(joined(A, evil), message(A, evil), message(A, "y" * 65_536), file_event(F1, evil, [A]),
                           started("t", evil, [A]), failed("t", evil), left(A, evil))
        texts = [line.who + line.text for line in state.chat] + [state.files.get(F1, FileRow("", "", 0)).name]
        texts += [state.transfers["t"].name, state.transfers["t"].detail]
        for text in texts:
            self.assertTrue(text.isprintable(), repr(text)[:100])
        self.assertLess(len(state.chat[2].text), MAX_LINE_CHARS + 100)
        self.assertIn("65,536 characters", state.chat[2].text)


class FakeNode:
    """Records what the window asks of it."""

    def __init__(self):
        self.name, self.node_id, self.port, self.settings = "Me", "d" * 32, 5000, Settings()
        self.events, self.calls, self.shared, self.stopped = queue.Queue(), [], [], False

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

    def chat(self, gui) -> list[str]:
        return gui.chat.get("1.0", "end").splitlines()[:-1]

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
                 started("t1", "f.bin", [A, B]), progress("t1", 3, 4, {A: 1, B: 2}))
        node.shared = [shared(F2)]
        self.settle(gui, node)
        self.assertEqual([gui.peers.item(i, "text") for i in gui.peers.get_children()], ["Ali", "Bob"])
        self.assertEqual(gui.peers_head["text"], "Peers (2)")
        self.assertEqual({i: (gui.files.item(i, "text"), *gui.files.item(i, "values")) for i in gui.files.get_children()},
                         {F1: ("f.bin", "1.5 KB", "2 peers"), F2: ("mine.txt", "10 B", "you")})
        card = gui._cards["t1"]
        self.assertEqual((float(card.bar["value"]), card.title["text"]), (75.0, "f.bin"))
        texts = [card._shares.itemcget(i, "text") for i in card._shares.find_all() if card._shares.type(i) == "text"]
        self.assertEqual(texts, ["Ali: 1", "Bob: 2"])
        colours = [card._shares.itemcget(i, "fill") for i in card._shares.find_all() if card._shares.type(i) == "rectangle"]
        ali, bob = gui.state.peer_colour(A), gui.state.peer_colour(B)
        self.assertNotEqual(ali, bob)
        self.assertEqual(colours, [ali, ali, bob, bob], "bar and legend")
        self.put(node, started("t2", "g.bin", [B]), progress("t2", 1, 4, {B: 1}))
        self.settle(gui, node)
        shares = gui._cards["t2"]._shares
        self.assertEqual(shares.itemcget(shares.find_all()[0], "fill"), bob, "the same colour in every download")
        self.assertEqual([line[7:] for line in self.chat(gui)], ["Ali joined", "Bob joined", "Ali: salam"])
        self.put(node, done("t1", {A: 2, B: 2}), left(A, "Ali"),
                 Event("peer_status", dict(node_id=B, reachable=False, last_seen=0)))
        self.settle(gui, node)
        self.assertEqual([(gui.peers.item(i, "text"), *gui.peers.item(i, "values")) for i in gui.peers.get_children()],
                         [("Bob", "no answer")])
        self.assertEqual(float(card.bar["value"]), 100.0)
        self.assertEqual(gui.files.item(F1, "values")[1], "1 peer")
        self.assertEqual(self.problems, [])

    def test_send(self):
        """G11.3: Send and Enter call the right Node method, and the line shows when it was delivered."""
        node = FakeNode()
        gui = self.window(node)
        self.put(node, joined(A, "Same"), joined(B, "Same"))
        self.settle(gui, node)
        self.assertEqual(list(gui.target["values"]), [EVERYONE, "Same (aaaaaaaa)", "Same (bbbbbbbb)"])
        gui.entry.insert(0, "to all")
        gui.send_button.invoke()
        gui.target.current(2)
        gui.target.event_generate("<<ComboboxSelected>>")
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
        self.pump(gui, lambda: "delivered, 3.0 ms" in self.chat(gui)[-1], 5, "delivered")
        self.assertEqual([line[7:] for line in self.chat(gui)][2:],
                         ["Me → Everyone: to all   delivered to 2 of 2, 2.0 ms", "Me → Same: to B   delivered, 3.0 ms"])

    def test_private_never_becomes_public(self):
        """G11.3: if the chosen peer leaves, the next message goes to nobody instead of everyone."""
        node = FakeNode()
        gui = self.window(node)
        gui.entry.insert(0, "alone")
        gui.send()
        self.put(node, joined(A, "Ali"), joined(B, "Bob"))
        self.settle(gui, node)
        gui.peers.selection_set(A)                      # a click on the peer chooses it
        self.pump(gui, lambda: gui.target.get() == "Ali (aaaaaaaa)", 2, "Ali is chosen")
        self.put(node, left(A, "Ali"))
        self.settle(gui, node)
        self.assertEqual(gui.target.get(), "Ali (has left)")
        gui.entry.delete(0, "end")
        gui.entry.insert(0, "secret")
        gui.send_button.invoke()
        self.settle(gui, node)
        self.assertEqual((node.calls, gui.entry.get()), ([], "secret"), "the text must stay and go nowhere")
        errors = [line.text for line in gui.state.chat if line.kind == "error"]
        self.assertEqual(errors, ["no peers connected, so nobody would get this message",
                                  "Ali has left. Choose who gets your message"])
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
        self.assertEqual(str(gui.download_button["state"]), "disabled")
        for file_id, state in ((F2, "disabled"), (F1, "normal")):
            gui.files.selection_set(file_id)
            self.pump(gui, lambda: str(gui.download_button["state"]) == state, 2, f"button {state}")
        gui.download_button.invoke()
        self.assertEqual(node.calls, [("download", F1)])
        self.settle(gui, node)
        self.assertEqual(gui._cards["t1"].title["text"], "f.bin", "shown at once, before the first event")
        gui.files.selection_set(F2)
        gui.download()                                  # a double click on an own file
        with mock.patch("peersync.ui.gui.filedialog.askopenfilename", side_effect=["", "D:/x/new.txt"]):
            gui.share_button.invoke()                   # cancelled
            gui.share_button.invoke()
        self.pump(gui, lambda: "sharing D:/x/new.txt" in self.chat(gui)[-1], 2, "shared")
        self.assertEqual(node.calls, [("download", F1), ("share", "D:/x/new.txt")])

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
        gui.files.selection_set(F1)
        self.pump(gui, lambda: str(gui.download_button["state"]) == "normal", 2, "chosen")
        with self.assertLogs("peersync.ui.gui", "ERROR") as logs:
            gui.download_button.invoke()
            node.events.put(Event("peer_joined", {}))   # an event without its fields
            node.events.put(joined(B, "Bob"))
            self.pump(gui, lambda: B in gui.state.peers, 2, "the next event is still handled")
        self.assertEqual(len(logs.output), 2)
        self.assertEqual([str(e) for e in self.problems], ["can't start new thread"], "the bad event is no window problem")
        self.settle(gui, node)
        text = "\n".join(self.chat(gui))
        for expected in ("x   not sent: too long", "could not share D:/x: can't read",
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
        self.pump(gui, lambda: gui.peers_head["text"] == "Peers (1)", 2, "the window goes on after the error")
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
                expected = ["".join(gui._line_parts(line)[::2]) for line in gui.state.chat]
                self.assertEqual(self.chat(gui), expected, f"seed 113, after {i + 1} messages")
        self.assertEqual(len(expected), MAX_CHAT_LINES)

    def test_small_window(self):
        """G11.3: in the smallest window everything stays usable, and the chat still shows the newest line."""
        node = FakeNode()
        gui = self.window(node)
        self.put(node, joined(A, "A long name of a peer"), file_event(F1, "a long file name.bin", [A]),
                 *(message(A, f"message {i}") for i in range(100)))
        self.settle(gui, node)

        def newest_visible():
            return gui.chat.bbox("end-2c") is not None

        self.assertTrue(newest_visible())
        gui.root.geometry("{}x{}".format(*gui.root.minsize()))
        self.pump(gui, lambda: (gui.root.winfo_width(), gui.root.winfo_height()) == gui.root.minsize(), 2, "smaller")
        gui.root.update()
        self.assertTrue(newest_visible(), "hidden by the smaller window")
        self.put(node, message(A, "the last one"))
        self.settle(gui, node)
        gui.root.update()
        self.assertTrue(newest_visible(), "a new message isn't followed any more")
        for table, column in ((gui.peers, "status"), (gui.files, "from")):
            widths = sum(table.column(c, "width") for c in ("#0", *table["columns"]))
            self.assertLessEqual(widths, table.winfo_width() + 1, f"the column {column!r} is cut off")
        for widget in (gui.entry, gui.send_button, gui.download_button, gui.share_button):
            self.assertTrue(widget.winfo_viewable() and widget.winfo_height() > 10, widget)
            self.assertLessEqual(widget.winfo_rooty() + widget.winfo_height(),
                                 gui.root.winfo_rooty() + gui.root.winfo_height())
        for i in range(5):                      # a busy window: several ticks before anything is drawn again
            self.put(node, *(message(A, f"tick {i} " + "word " * 150) for _ in range(20)))
            gui.root.after_cancel(gui._next_tick)       # _tick() plans the next one itself
            gui._tick()
        gui.root.update()
        self.assertTrue(newest_visible(), "lost the newest line while the window was busy")
        gui.chat.yview_moveto(0)                # reading old messages: a new one must not scroll away
        self.put(node, message(A, "one more"))
        self.settle(gui, node)
        self.assertEqual(gui.chat.yview()[0], 0.0)

    def test_cards_are_reused(self):
        """G11.3: the card of an old download is used again, and shows nothing of the old one."""
        node = FakeNode()
        gui = self.window(node)
        self.put(node, joined(A, "Ali"), joined(B, "Bob"))
        for i in range(MAX_TRANSFERS):
            self.put(node, started(f"t{i}", f"file {i}", [A, B]), progress(f"t{i}", 1, 2, {A: 1, B: 1}))
        self.put(node, failed("t0", "no sources"), done("t1", {A: 2}))
        self.settle(gui, node)
        cards, newest = set(gui._cards.values()), gui._cards[f"t{MAX_TRANSFERS - 1}"]
        old, empty_height = gui._cards["t0"], 1
        self.assertGreater(int(old._shares["height"]), empty_height)
        self.put(node, started("new", "new file", [B]))
        self.settle(gui, node)
        self.assertIs(gui._cards["new"], old)
        self.assertNotIn("t0", gui._cards)
        self.assertEqual((old.title["text"], old.detail["text"], float(old.bar["value"]), str(old.detail["style"])),
                         ("new file", "0%, 1.5 KB from 1 peer", 0.0, "Dim.TLabel"))
        self.assertEqual((old._shares.find_all(), int(old._shares["height"])), ((), empty_height))
        self.assertEqual(gui.transfers.pack_slaves()[:2], [old.frame, newest.frame], "the newest is on top")
        self.put(node, started("new2", "new file 2", [B]), done("new2", {B: 1}))
        self.settle(gui, node)
        self.assertEqual(set(gui._cards.values()), cards, "no new card was made")

        def check_visible(what):
            self.settle(gui, node)
            self.assertEqual(len(gui._cards), MAX_TRANSFERS, what)
            self.assertEqual({str(w) for w in gui.transfers.pack_slaves()}, {str(c.frame) for c in gui._cards.values()}, what)
            self.assertEqual(len(gui.transfers.pack_slaves()), MAX_TRANSFERS, what)

        self.put(node, *(started(f"more{i}", "f", [B]) for i in range(5)))
        self.settle(gui, node)
        self.assertGreater(len(gui._cards), MAX_TRANSFERS, "running downloads are never dropped")
        self.put(node, *(done(t, {B: 1}) for t in list(gui.state.transfers)))
        check_visible("the cards of dropped downloads are hidden")
        self.put(node, *(started(f"last{i}", "f", [B]) for i in range(3)))
        check_visible("several hidden cards are used, each for one download")

    def test_chat_and_downloads_take_turns(self):
        """G11.2: one tick never draws both slow parts, and while both are busy, neither has to wait long."""
        node = FakeNode()
        gui = self.window(node)
        self.put(node, joined(A, "Ali"), started("t1", "f", [A]))
        self.settle(gui, node)
        gui.root.after_cancel(gui._next_tick)           # from here on, the test decides when a tick runs

        def shown():
            return len(self.chat(gui)), float(gui._cards["t1"].bar["value"])

        before, drawn = shown(), []
        for i in range(1, 11):
            self.put(node, message(A, f"message {i}"), progress("t1", i, 100, {A: i}))
            gui._tick()
            gui.root.after_cancel(gui._next_tick)
            after = shown()
            drawn.append("".join(what for what, a, b in zip(("chat", "card"), before, after) if a != b))
            before = after
        self.assertEqual(sorted(drawn[:2]), ["card", "chat"])
        self.assertEqual(drawn, drawn[:2] * 5, "they take turns")
        gui._tick()
        self.assertEqual(shown(), (1 + 10, 10.0), "nothing got lost")
        self.assertEqual([line[7:] for line in self.chat(gui)][1:], [f"Ali: message {i}" for i in range(1, 11)])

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
                self.assertEqual(gui.peers_head["text"], "Peers (1)")
                self.assertEqual(self.problems, [])
                gui.close()

    def test_flood(self):
        """G11.2: 10,000 events at once are all shown, and no tick takes more than 50 ms."""
        node, rng = FakeNode(), random.Random(112)
        gui = self.window(node)
        gui.root.update()
        peers = [f"{i:032x}" for i in range(50)]
        events = [joined(p, f"peer {i}") for i, p in enumerate(peers)]
        events += [started(f"t{i}", f"file {i}", peers[:8]) for i in range(100)]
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
        self.assertEqual(set(gui.peers.get_children()), set(peers))
        self.assertEqual(set(gui.files.get_children()), set(gui.state.files))
        self.assertEqual(len(gui._cards), MAX_TRANSFERS)
        self.assertEqual({float(card.bar["value"]) for card in gui._cards.values()}, {100.0})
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
        self.assertIn("slow   sending…", self.chat(gui)[1])
        release.set()
        self.pump(gui, lambda: self.chat(gui)[1].endswith("sent"), 2, "sent")


class TestWithNodes(WindowTestCase):

    def test_only_main_thread_uses_tk(self):
        """G11.4: during a real download from 3 sources, every single Tk call comes from the main thread."""
        calls = []

        class Proxy:
            """Stands between all widgets and Tcl, and notes which thread calls."""

            def __init__(self, real):
                object.__setattr__(self, "real", real)

            def __getattr__(self, name):
                calls.append(threading.current_thread())
                return getattr(self.real, name)

        nodes = self.cluster(4, hooks={i: TestHooks(delay_per_chunk_s=0.005) for i in range(3)})
        d, sources = nodes[3], nodes[:3]
        path = make_random_file(self.tmp / "f", 200 * SMALL.CHUNK_SIZE, seed=114)
        file_id = self.share_from(sources, d, path)
        gui = self.window(d, Proxy)
        self.pump(gui, lambda: gui.files.exists(file_id) and len(gui.state.peers) == 3, 5, "file and peers shown")
        gui.files.selection_set(file_id)
        gui.root.update()
        gui.download_button.invoke()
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
